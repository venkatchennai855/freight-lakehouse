#!/usr/bin/env bash
# Load files from the middle of the period after everything else, then check that the pipeline
# still matches the answer key. Uses its own "replay" target, so dev tables are not touched.
#
# Usage: scripts/check_late_arrivals.sh <databricks-profile>
# Run it on a fresh replay target. Remove the target afterwards with:
#   databricks bundle destroy --target replay --profile <databricks-profile>
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Stops Git Bash on Windows from rewriting volume paths.

profile=${1:?Usage: scripts/check_late_arrivals.sh <databricks-profile>}
cd "$(dirname "$0")/.."
mkdir -p data
work=$(mktemp -d data/replay.XXXXXX) # Relative, and ignored by Git.
trap 'rm -rf "$work"' EXIT

# Customer changes, original manifests whose corrections load first, and tracking events.
held_back=(
  customers/2026-01-03.json customers/2026-01-04.json customers/2026-01-05.json
  shipments/M20260103-A.xml shipments/M20260104-A.xml shipments/M20260106-A.xml
  tracking_events/2026-01-05.json tracking_events/2026-01-06.json
)

python -m freight.generator --out "$work/data" --seed 42
for file in "${held_back[@]}"; do
  mkdir -p "$work/late/$(dirname "$file")"
  mv "$work/data/landing/$file" "$work/late/$file"
done

databricks bundle deploy --target replay --profile "$profile"
volume=$(databricks bundle summary --target replay --profile "$profile" --output json |
  python -c "import json, sys
schema = json.load(sys.stdin)['resources']['schemas']['bronze']
print('dbfs:/Volumes/{catalog_name}/{name}/landing'.format(**schema))")

if databricks fs ls "$volume/shipments" --profile "$profile" > /dev/null 2>&1; then
  echo "The replay target already holds data. Destroy it first." >&2
  exit 1
fi

echo "Run 1: everything except the held-back files"
databricks fs cp "$work/data/landing" "$volume" --recursive --profile "$profile" > /dev/null
databricks bundle run freight --target replay --profile "$profile"

echo "Run 2: the held-back files, then reconciliation"
databricks fs cp "$work/late" "$volume" --recursive --profile "$profile" > /dev/null
databricks fs cp "$work/data/answer_key.json" "$volume/answer_key.json" --profile "$profile"
databricks bundle run freight_refresh --target replay --profile "$profile"
