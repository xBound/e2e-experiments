#include "duckdb/main/query_profiler.hpp"
#include <cstdio>

int main() {
	duckdb::OperatorInformation info;
	for (duckdb::idx_t bytes : {100, 120, 80, 150}) {
		info.AddMetric(duckdb::MetricType::SYSTEM_PEAK_BUFFER_MEMORY, bytes);
	}
	if (info.system_peak_buffer_manager_memory != 150) {
		std::fprintf(stderr, "Expected peak 150, got %llu\n",
		             static_cast<unsigned long long>(info.system_peak_buffer_manager_memory));
		return 1;
	}
	std::puts("Peak-memory regression passed: max(100, 120, 80, 150) = 150.");
}
