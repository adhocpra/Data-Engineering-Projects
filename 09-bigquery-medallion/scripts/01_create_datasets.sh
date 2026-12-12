#!/usr/bin/env bash
# Create the medallion datasets. Run once per GCP project.
# Prereq: gcloud auth login && gcloud config set project YOUR_PROJECT
set -euo pipefail

PROJECT="${GCP_PROJECT:?Set GCP_PROJECT first, e.g. export GCP_PROJECT=my-sandbox-project}"
LOCATION="${BQ_LOCATION:-US}"

for ds in raw staging marts snapshots; do
  echo "Creating dataset ${PROJECT}:${ds} (location ${LOCATION}) ..."
  bq --project_id="${PROJECT}" mk --dataset \
     --location="${LOCATION}" \
     --description="Medallion layer: ${ds} (bigquery-medallion project)" \
     "${PROJECT}:${ds}" || echo "  (already exists — continuing)"
done

echo "Datasets ready. Verify with: bq ls ${PROJECT}:"
