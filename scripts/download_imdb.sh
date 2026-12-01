#!/bin/bash
set -e

# download into datasets folder in directory of this script
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
mkdir -p "$SCRIPT_DIR/datasets/imdb/sf1"
pushd "$SCRIPT_DIR/datasets/imdb/sf1"

# # download the data
if command -v wget >/dev/null 2>&1; then
    echo "Using Wget"
    wget https://event.cwi.nl/da/job/imdb.tgz
elif command -v curl >/dev/null 2>&1; then
    echo "Using Curl"
    curl --fail --location --output imdb.tgz https://event.cwi.nl/da/job/imdb.tgz
else
    echo "Error: Neither wget nor curl is available" >&2
    exit 1
fi

# Create target directory if not exists
ls -l
tar zxvf imdb.tgz
rm imdb.tgz

popd
