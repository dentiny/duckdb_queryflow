#include "flow_html_exporter.hpp"

#include "flow_jsonl_writer.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"
#include "duckdb/common/serializer/write_stream.hpp"

namespace duckdb {

namespace {

//! Writes JSON into a script element. '<' only appears inside JSON strings, where \u003c is the same character, so
//! escaping it keeps the data from closing the element, whatever the query or the plan quote
class ScriptDataStream : public WriteStream {
public:
	explicit ScriptDataStream(WriteStream &out_p) : out(out_p) {
	}

	void WriteData(const_data_ptr_t data, idx_t size) override {
		escaped.clear();
		for (idx_t i = 0; i < size; i++) {
			if (data[i] == '<') {
				escaped += "\\u003c";
			} else {
				escaped += static_cast<char>(data[i]);
			}
		}
		out.WriteData(const_data_ptr_cast(escaped.data()), escaped.size());
	}

private:
	WriteStream &out;
	string escaped;
};

} // namespace

void FlowHtmlExporter::Write(WriteStream &out, const vector<shared_ptr<const FlowQueryRecord>> &records,
                             bool include_sql) {
	FlowHtmlTemplate::WriteHead(out);
	ScriptDataStream data(out);
	FlowJsonlWriter writer(data, include_sql);
	for (auto &record : records) {
		writer.WriteQuery(*record);
	}
	FlowHtmlTemplate::WriteTail(out);
}

idx_t FlowHtmlExporter::WriteFile(ClientContext &context, const string &path,
                                  const vector<shared_ptr<const FlowQueryRecord>> &records, bool include_sql) {
	auto &fs = FileSystem::GetFileSystem(context);
	BufferedFileWriter file(fs, path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW, context);
	Write(file, records, include_sql);
	file.Close();
	return file.GetTotalWritten();
}

} // namespace duckdb
