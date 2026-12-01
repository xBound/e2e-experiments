#!/usr/bin/env bash
set -euo pipefail

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
destination="${1:-$root/datasets/stats/sf1}"
if [[ -e "$destination" ]]; then
    echo "Destination already exists: $destination" >&2
    exit 1
fi
mkdir -p "$(dirname -- "$destination")"
temporary="$(mktemp -d "$(dirname -- "$destination")/.stats-download.XXXXXX")"
trap 'rm -rf -- "$temporary"' EXIT
base="https://raw.githubusercontent.com/fdbresearch/LpBound/main/data/datasets/stats"
for file in badges.csv comments.csv postHistory.csv postLinks.csv posts.csv tags.csv users.csv votes.csv; do
    curl --fail --location --retry 3 --output "$temporary/$file" "$base/$file"
done
mv -- "$temporary" "$destination"
trap - EXIT
printf 'STATS CSV files: %s\n' "$destination"
