#!/usr/bin/env bash
# Rebuild the QA target from scratch, load the sample data, run the pipeline and reconcile.
# Fails if any step fails or any count differs from the answer key.
#
# Everything in QA is deleted first: Auto Loader skips files it has already read, so new code
# would otherwise not be tested on the full data. The results stay in place afterwards.
#
# Usage: scripts/check_qa.sh <data-directory> [databricks-profile]
# GitHub Actions leaves out the profile and signs in with environment variables.
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Stops Git Bash on Windows from rewriting volume paths.

usage="Usage: scripts/check_qa.sh <data-directory> [databricks-profile]"
data=${1:?$usage}
cd "$(dirname "$0")/.."

auth=()
if [[ -n "${2:-}" ]]; then
  auth=(--profile "$2")
elif [[ -z "${DATABRICKS_CLIENT_ID:-}" ]]; then
  echo "Name a profile, so that a default one is never used by accident. $usage" >&2
  exit 1
fi
if [[ ! -f "$data/answer_key.json" ]]; then
  echo "No answer key in $data. Run: python -m freight.generator --out $data --seed 42" >&2
  exit 1
fi

databricks bundle validate --strict --target qa "${auth[@]}"

echo "Removing the previous QA deployment"
databricks bundle destroy --target qa --auto-approve "${auth[@]}"

echo "Deploying"
databricks bundle deploy --target qa "${auth[@]}"

echo "Loading the sample data"
volume=dbfs:/Volumes/$(databricks bundle summary --target qa --output json "${auth[@]}" |
  python -c "import json, sys
schema = json.load(sys.stdin)['resources']['schemas']['bronze']
print('{catalog_name}/{name}/landing'.format(**schema))")
databricks fs cp "$data/landing" "$volume" --recursive "${auth[@]}" > /dev/null
databricks fs cp "$data/answer_key.json" "$volume/answer_key.json" "${auth[@]}"

echo "Running the pipeline and reconciliation"
databricks bundle run freight_refresh --target qa "${auth[@]}"
