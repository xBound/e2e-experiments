#!/usr/bin/env bash
set -euo pipefail

project_root="$(cd -- "$(dirname -- "$0")/.." && pwd)"
script_dir="$project_root/duckdb"
python="${DUCKDB_MEMORY_PYTHON:-$project_root/.venv/bin/python}"
engine="${DUCKDB_MEMORY_SOURCE:-$script_dir/.build/engine}"
bindings="${DUCKDB_MEMORY_BINDINGS:-$script_dir/.build/bindings}"
deps="${DUCKDB_MEMORY_DEPS:-$script_dir/.build/deps}"
patch="$script_dir/hash_memory.patch"
repartition_patch="$script_dir/repartition_working_set.patch"
round_patch="$script_dir/hash_round_headroom.patch"
resident_patch="$script_dir/small_build_residency.patch"
spill_patch="$script_dir/spill_io_counters.patch"
direct_patch="$script_dir/spill_direct_io.patch"
build="${DUCKDB_MEMORY_BUILD_DIR:-$bindings/build/spill-direct-io}"

mkdir -p "$(dirname "$engine")" "$(dirname "$bindings")"

if [[ ! -d "$engine/.git" ]]; then
    git clone --depth 1 --branch v1.5.6 https://github.com/duckdb/duckdb.git "$engine"
fi
if [[ ! -d "$bindings/.git" ]]; then
    git clone --depth 1 --branch v1.5.6 https://github.com/duckdb/duckdb-python.git "$bindings"
fi
if ! git -C "$engine" apply --reverse --check "$resident_patch" 2>/dev/null; then
    if ! git -C "$engine" apply --reverse --check "$round_patch" 2>/dev/null; then
        if ! git -C "$engine" apply --reverse --check "$repartition_patch" 2>/dev/null; then
            if ! git -C "$engine" apply --reverse --check "$patch" 2>/dev/null; then
                git -C "$engine" apply --check "$patch"
                git -C "$engine" apply "$patch"
            fi
            git -C "$engine" apply --check "$repartition_patch"
            git -C "$engine" apply "$repartition_patch"
        fi
        git -C "$engine" apply --check "$round_patch"
        git -C "$engine" apply "$round_patch"
    fi
    git -C "$engine" apply --check "$resident_patch"
    git -C "$engine" apply "$resident_patch"
fi
if ! git -C "$engine" apply --reverse --check "$direct_patch" 2>/dev/null; then
    if ! git -C "$engine" apply --reverse --check "$spill_patch" 2>/dev/null; then
        git -C "$engine" apply --check "$spill_patch"
        git -C "$engine" apply "$spill_patch"
    fi
    git -C "$engine" apply --check "$direct_patch"
    git -C "$engine" apply "$direct_patch"
fi
# This I/O/layout change has its own experimental build identity. Do not
# silently admit references from earlier binaries or from a different I/O mode.
printf '[]\n' > "$bindings/reference_compatible_native_sha256.json"
if [[ ! -x "$deps/cmake/data/bin/cmake" ]]; then
    "$python" -m pip install --index-url https://pypi.org/simple --target "$deps" \
        'scikit-build-core>=0.11.4' 'pybind11>=2.13' 'setuptools_scm>=8' 'cmake>=3.29,<4'
fi
export PYTHONPATH="$deps${PYTHONPATH:+:$PYTHONPATH}"
"${DUCKDB_MEMORY_CXX:-clang++}" -std=c++11 -O2 -I"$engine/src/include" -I"$engine/third_party/fmt/include" \
    "$script_dir/check_peak.cpp" -o "$bindings/check_peak"
"$bindings/check_peak"
"${DUCKDB_MEMORY_CXX:-clang++}" -std=c++11 -O2 -pthread -I"$engine/src/include" \
    -I"$engine/third_party/fmt/include" "$script_dir/check_spill_io.cpp" -o "$bindings/check_spill_io"
"$bindings/check_spill_io"
cmake="$deps/cmake/data/bin/cmake"
# Regenerate cached absolute paths when the source/build tree has been moved.
"$cmake" --fresh -S "$bindings" -B "$build" -G Ninja \
    -DCMAKE_BUILD_TYPE=Release -DDUCKDB_SOURCE_PATH="$engine" \
    -DPython_EXECUTABLE="$python" -Dpybind11_DIR="$deps/pybind11/share/cmake/pybind11" \
    '-DBUILD_EXTENSIONS=core_functions;parquet' -DBUILD_SHELL=OFF -DBUILD_UNITTESTS=OFF \
    -DCMAKE_CXX_FLAGS_RELEASE=-O2 -DCMAKE_C_FLAGS_RELEASE=-O2
"$cmake" --build "$build" --target _duckdb --parallel "${DUCKDB_MEMORY_JOBS:-4}"
"$python" - "$engine" "$build" "$patch" "$repartition_patch" "$round_patch" "$resident_patch" "$spill_patch" "$direct_patch" \
    "$bindings/reference_compatible_native_sha256.json" <<'PY'
import hashlib
import json
from pathlib import Path
import subprocess
import sys
engine, build, patch, repartition_patch, round_patch, resident_patch, spill_patch, direct_patch, compatibility = map(Path, sys.argv[1:])
module = next(build.glob('_duckdb*.so'))
manifest = {
    'duckdb_revision': subprocess.check_output(['git', '-C', str(engine), 'rev-parse', 'HEAD'], text=True).strip(),
    'patch_sha256': hashlib.sha256(patch.read_bytes()).hexdigest(),
    'native_module_sha256': hashlib.sha256(module.read_bytes()).hexdigest(),
    'peak_counter_fixed': True,
    'scan_storage_version': 1,
    'external_reservation_fix': 'duckdb/duckdb#25343-v1.5.6-backport',
    'repartition_working_set_fix': 'cost-aware-v3',
    'repartition_working_set_patch_sha256': hashlib.sha256(repartition_patch.read_bytes()).hexdigest(),
    'hash_round_headroom_patch_sha256': hashlib.sha256(round_patch.read_bytes()).hexdigest(),
    'small_build_residency_patch_sha256': hashlib.sha256(resident_patch.read_bytes()).hexdigest(),
    'spill_io_counter_version': 1,
    'spill_io_counters_patch_sha256': hashlib.sha256(spill_patch.read_bytes()).hexdigest(),
    'spill_io_scope': 'Database-instance I/O during each profiling window; concurrent queries are included.',
    'spill_direct_io_version': 1,
    'spill_direct_io_patch_sha256': hashlib.sha256(direct_patch.read_bytes()).hexdigest(),
    'spill_direct_io_default': False,
    'reference_compatible_native_sha256': json.loads(compatibility.read_text()),
}
(build / 'hash_memory_build.json').write_text(json.dumps(manifest, indent=2) + '\n')
PY
printf '\nCompiled Python module directory: %s\n' "$build"
