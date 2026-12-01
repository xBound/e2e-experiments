// Exercise real grouped/compressed and variable-size spill I/O, not just flags.
#include "duckdb.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/storage/buffer/buffer_pool.hpp"
#include "duckdb/storage/spill_direct_io.hpp"

#include <cstdio>
#include <cstring>
#include <stdexcept>

using namespace duckdb;

static void Query(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		throw std::runtime_error(result->GetError());
	}
}

int main(int argc, char **argv) {
	if (argc != 3) {
		throw std::runtime_error("Usage: check_spill_direct_io EMPTY_TEMP_DIRECTORY true|false");
	}
	const bool direct = string(argv[2]) == "true";
	DBConfig config;
	config.SetOptionByName("threads", Value::BIGINT(1));
	config.SetOptionByName("temp_directory", Value(argv[1]));
	config.SetOptionByName("spill_direct_io", Value::BOOLEAN(direct));
	DuckDB db(nullptr, &config);
	Connection con(db);
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	auto &counters = manager.GetBufferPool().GetSpillIOCounters();
	Query(con, "CALL enable_logging('FileSystem')");
	for (idx_t i = 0; i < 24; i++) {
		// Alternate compressed/repetitive data, incompressible data and .block.
		const idx_t payload_size = i % 3 == 2 ? manager.GetBlockSize() * 3 : manager.GetBlockSize();
		auto block = manager.AllocateTemporaryMemory(MemoryTag::HASH_TABLE, payload_size, false);
		auto pin = manager.Pin(block);
		if (i % 3 == 1) {
			uint64_t state = i + 1;
			for (idx_t j = 0; j < pin.GetFileBuffer().Size(); j++) {
				state ^= state << 13;
				state ^= state >> 7;
				state ^= state << 17;
				pin.Ptr()[j] = data_t(state);
			}
		} else {
			std::memset(pin.Ptr(), int(i), pin.GetFileBuffer().Size());
		}
		manager.WriteTemporaryBuffer(MemoryTag::HASH_TABLE, block->BlockId(), pin.GetFileBuffer());
		auto changed = con.Query(string("SET spill_direct_io=") + (direct ? "false" : "true"));
		if (!changed->HasError()) {
			throw std::runtime_error("Mode changed with live temporary files");
		}
		auto restored = manager.ReadTemporaryBuffer(QueryContext(), MemoryTag::HASH_TABLE, *block, nullptr);
		if (restored->Size() != pin.GetFileBuffer().Size() ||
		    std::memcmp(restored->buffer, pin.Ptr(), restored->Size()) != 0) {
			throw std::runtime_error("Spill round-trip changed bytes");
		}
	}
	Query(con, "CALL disable_logging()");
	auto result = con.Query(
	    "SELECT coalesce(sum(bytes) FILTER (WHERE op='READ'),0)::UBIGINT, "
	    "coalesce(sum(bytes) FILTER (WHERE op='WRITE'),0)::UBIGINT, "
	    "count(*) FILTER (WHERE path LIKE '%.block' AND op='WRITE'), "
	    "count(*) FILTER (WHERE path LIKE '%S32K%' AND op='WRITE'), "
	    "count(*) FILTER (WHERE path LIKE '%DEFAULT%' AND op='WRITE') "
	    "FROM duckdb_logs_parsed('FileSystem')");
	if (result->HasError()) {
		throw std::runtime_error(result->GetError());
	}
	if (!counters.GetRead() || counters.GetRead() != result->GetValue<uint64_t>(0, 0) ||
	    counters.GetWritten() != result->GetValue<uint64_t>(1, 0) ||
	    !result->GetValue<int64_t>(2, 0) || !result->GetValue<int64_t>(3, 0) || !result->GetValue<int64_t>(4, 0)) {
		throw std::runtime_error("Spill counters/logs or expected formats differ");
	}
	if (direct) {
		if (!con.Query("SET temp_file_encryption=true")->HasError()) {
			throw std::runtime_error("Encrypted direct spills must be rejected");
		}
		if (!con.Query("SET SESSION spill_direct_io=false")->HasError()) {
			throw std::runtime_error("Session-specific spill mode must be rejected");
		}
	}
	// Deliberately offset the user pointer: the helper must bounce it correctly.
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	fs.CreateDirectory(argv[1]);
	auto path = fs.JoinPath(argv[1], "unaligned-helper.bin");
	auto handle = OpenSpillFile(*db.instance, path,
	                            FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
	if (handle->GetFlags().DirectIO() != direct) {
		throw std::runtime_error("Wrong file open mode");
	}
	vector<data_t> data(SPILL_DIRECT_IO_CHUNK * 2 + 1, 37);
	SpillBufferIO(*db.instance, QueryContext(), *handle, data.data() + 1, data.size() - 1, 0, true);
	std::memset(data.data(), 0, data.size());
	SpillBufferIO(*db.instance, QueryContext(), *handle, data.data() + 1, data.size() - 1, 0, false);
	for (idx_t i = 1; i < data.size(); i++) {
		if (data[i] != 37) {
			throw std::runtime_error("Unaligned multi-chunk round-trip changed bytes");
		}
	}
	handle.reset();
	fs.RemoveFile(path);
	std::printf("%s: 24 spill round-trips (.tmp compressed/raw and .block); counters match; misaligned helper passed.\n",
	            direct ? "DIRECT" : "BUFFERED");
}
