// Directly exercise grouped .tmp and variable-sized .block I/O in the built engine.
#include "duckdb.hpp"
#include "duckdb/common/file_buffer.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/storage/buffer/buffer_pool.hpp"
#include <cstdio>
#include <cstring>

using namespace duckdb;

static void Query(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		throw std::runtime_error(result->GetError());
	}
}

int main(int argc, char **argv) {
	if (argc != 2) {
		std::fputs("Supply an empty spill-directory path.\n", stderr);
		return 1;
	}
	DBConfig config;
	config.SetOptionByName("temp_directory", Value(argv[1]));
	DuckDB db(nullptr, &config);
	Connection con(db);
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	auto &counters = manager.GetBufferPool().GetSpillIOCounters();
	Query(con, "CALL enable_logging('FileSystem')");
	for (idx_t i = 0; i < 32; i++) {
		// The larger allocation takes the variable-sized .block path.
		const idx_t payload_size = i % 2 ? manager.GetBlockSize() * 3 : manager.GetBlockSize();
		auto block = manager.AllocateTemporaryMemory(MemoryTag::HASH_TABLE, payload_size, false);
		auto pin = manager.Pin(block);
		std::memset(pin.Ptr(), static_cast<int>(i), pin.GetFileBuffer().Size());
		manager.WriteTemporaryBuffer(MemoryTag::HASH_TABLE, block->BlockId(), pin.GetFileBuffer());
		auto restored = manager.ReadTemporaryBuffer(QueryContext(), MemoryTag::HASH_TABLE, *block, nullptr);
		if (restored->Size() != pin.GetFileBuffer().Size() ||
		    std::memcmp(restored->buffer, pin.Ptr(), restored->Size()) != 0) {
			std::fputs("Spill buffer round-trip changed data.\n", stderr);
			return 1;
		}
	}
	Query(con, "CALL disable_logging()");
	auto result = con.Query(
	    "SELECT coalesce(sum(bytes) FILTER (WHERE op='READ'),0)::UBIGINT, "
	    "coalesce(sum(bytes) FILTER (WHERE op='WRITE'),0)::UBIGINT, "
	    "count(*) FILTER (WHERE path LIKE '%.block' AND op='WRITE'), "
	    "count(*) FILTER (WHERE path LIKE '%.tmp' AND op='WRITE') "
	    "FROM duckdb_logs_parsed('FileSystem')");
	if (result->HasError()) {
		throw std::runtime_error(result->GetError());
	}
	const auto reads = result->GetValue<uint64_t>(0, 0);
	const auto writes = result->GetValue<uint64_t>(1, 0);
	if (!reads || reads != counters.GetRead() || writes != counters.GetWritten() ||
	    !result->GetValue<int64_t>(2, 0) || !result->GetValue<int64_t>(3, 0)) {
		std::fprintf(stderr, "Spill totals differ: logged %llu/%llu, counters %llu/%llu.\n",
		             static_cast<unsigned long long>(reads), static_cast<unsigned long long>(writes),
		             static_cast<unsigned long long>(counters.GetRead()),
		             static_cast<unsigned long long>(counters.GetWritten()));
		return 1;
	}
	std::printf("Both spill formats match logs exactly: %llu read / %llu written bytes.\n",
	            static_cast<unsigned long long>(reads), static_cast<unsigned long long>(writes));
}
