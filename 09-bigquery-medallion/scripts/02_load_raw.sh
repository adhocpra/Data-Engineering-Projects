#!/usr/bin/env bash
# Load the synthetic extracts into the raw dataset with the bq CLI.
# Local-file loads are free and need no Cloud Storage bucket.
# (--replace makes re-runs idempotent; raw is a landing zone, not history.)
set -euo pipefail

PROJECT="${GCP_PROJECT:?Set GCP_PROJECT first, e.g. export GCP_PROJECT=my-sandbox-project}"
DATA_DIR="${1:-data}"

echo "Loading providers (CSV) ..."
bq --project_id="${PROJECT}" load \
  --source_format=CSV --skip_leading_rows=1 --replace \
  --autodetect \
  "${PROJECT}:raw.raw_providers" "${DATA_DIR}/providers.csv"

echo "Loading encounters (CSV) ..."
bq --project_id="${PROJECT}" load \
  --source_format=CSV --skip_leading_rows=1 --replace \
  --autodetect \
  "${PROJECT}:raw.raw_encounters" "${DATA_DIR}/encounters.csv"

echo "Loading claims (newline-delimited JSON) ..."
bq --project_id="${PROJECT}" load \
  --source_format=NEWLINE_DELIMITED_JSON --replace \
  --autodetect \
  "${PROJECT}:raw.raw_claims" "${DATA_DIR}/claims.jsonl"

echo "Row counts:"
for t in raw_providers raw_encounters raw_claims; do
  bq --project_id="${PROJECT}" query --use_legacy_sql=false --format=csv \
    "SELECT '${t}' AS table_name, COUNT(*) AS rows FROM \`${PROJECT}.raw.${t}\`"
done

# --- Alternative: load from Cloud Storage instead of local files -----------
# gcloud storage buckets create "gs://${PROJECT}-landing" --location=US
# gcloud storage cp data/* "gs://${PROJECT}-landing/"
# bq load --source_format=NEWLINE_DELIMITED_JSON --autodetect \
#   "${PROJECT}:raw.raw_claims" "gs://${PROJECT}-landing/claims.jsonl"
