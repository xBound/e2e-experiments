#include "duckdb/storage/buffer/spill_io_counters.hpp"
#include <cstdio>
#include <thread>
#include <vector>

int main() {
	duckdb::SpillIOCounters counters;
	const duckdb::idx_t threads = 8;
	const duckdb::idx_t iterations = 100000;
	std::vector<std::thread> workers;
	for (duckdb::idx_t thread = 0; thread < threads; thread++) {
		workers.emplace_back([&]() {
			for (duckdb::idx_t i = 0; i < iterations; i++) {
				counters.AddRead(17);
				counters.AddWritten(31);
				// Exercise reads during concurrent updates as well.
				(void)counters.GetRead();
			}
		});
	}
	for (auto &worker : workers) {
		worker.join();
	}
	if (counters.GetRead() != threads * iterations * 17 ||
	    counters.GetWritten() != threads * iterations * 31) {
		std::fputs("Concurrent spill counter updates were lost.\n", stderr);
		return 1;
	}
	const auto before = counters.GetWritten();
	counters.AddWritten(4096);
	if (counters.GetWritten() - before != 4096) {
		return 1;
	}
	std::puts("Spill counter regression passed: concurrent increments and interval snapshots.");
}
