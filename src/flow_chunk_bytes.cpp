#include "flow_chunk_bytes.hpp"

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/vector.hpp"

namespace duckdb {

namespace {

uint64_t RangeBytes(const RecursiveUnifiedVectorFormat &format, idx_t offset, idx_t count);

uint64_t ValueBytes(const RecursiveUnifiedVectorFormat &format, idx_t row) {
	auto &unified = format.unified;
	auto index = unified.sel->get_index(row);
	if (!unified.validity.RowIsValid(index)) {
		return 0;
	}
	switch (unified.physical_type) {
	case PhysicalType::VARCHAR:
		return UnifiedVectorFormat::GetData<string_t>(unified)[index].GetSize();
	case PhysicalType::LIST: {
		auto &entry = UnifiedVectorFormat::GetData<list_entry_t>(unified)[index];
		return RangeBytes(format.children[0], entry.offset, entry.length);
	}
	case PhysicalType::ARRAY: {
		// The child of an array holds the elements of every array back to back, after resolving any dictionary
		auto array_size = ArrayType::GetSize(format.logical_type);
		return RangeBytes(format.children[0], index * array_size, array_size);
	}
	case PhysicalType::STRUCT: {
		// A struct is never a dictionary, so its fields are at the same index as the struct itself
		uint64_t bytes = 0;
		for (auto &child : format.children) {
			bytes += ValueBytes(child, index);
		}
		return bytes;
	}
	default:
		return TypeIsConstantSize(unified.physical_type) ? GetTypeIdSize(unified.physical_type) : 0;
	}
}

uint64_t RangeBytes(const RecursiveUnifiedVectorFormat &format, idx_t offset, idx_t count) {
	auto physical_type = format.unified.physical_type;
	if (TypeIsConstantSize(physical_type) && format.unified.validity.CannotHaveNull()) {
		return count * GetTypeIdSize(physical_type);
	}
	uint64_t bytes = 0;
	for (idx_t row = offset; row < offset + count; row++) {
		bytes += ValueBytes(format, row);
	}
	return bytes;
}

} // namespace

uint64_t FlowChunkBytes(const DataChunk &chunk) {
	uint64_t bytes = 0;
	for (idx_t column = 0; column < chunk.ColumnCount(); column++) {
		RecursiveUnifiedVectorFormat format;
		Vector::RecursiveToUnifiedFormat(chunk.data[column], format);
		bytes += RangeBytes(format, 0, chunk.size());
	}
	return bytes;
}

} // namespace duckdb
