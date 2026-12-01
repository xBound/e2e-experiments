#!/usr/bin/env bash
set -euo pipefail

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
destination="${1:-$root/datasets/so_dba/sf1}"
if [[ -e "$destination" ]]; then
    echo "Destination already exists: $destination" >&2
    exit 1
fi
mkdir -p "$(dirname -- "$destination")"
temporary="$(mktemp -d "$(dirname -- "$destination")/.so-dba-download.XXXXXX")"
trap 'rm -rf -- "$temporary"' EXIT
curl --fail --location --retry 3 --output "$temporary/archive.tar.gz" \
    'https://db.in.tum.de/~schmidt/data/stackoverflow_dba.tar.gz'
tar -xzf "$temporary/archive.tar.gz" -C "$temporary"
for file in Badges.csv Comments.csv Users.csv Tags.csv Posts.csv Votes.csv PostHistory.csv PostLinks.csv; do
    if [[ ! -f "$temporary/stackoverflow_dba/$file" ]]; then
        echo "Archive is missing $file" >&2
        exit 1
    fi
done
mv -- "$temporary/stackoverflow_dba" "$destination"
printf 'SO-Dba CSV files: %s\n' "$destination"
