-- SQL alternative to scripts/01_create_datasets.sh (run in the BigQuery console).
-- Replace YOUR_GCP_PROJECT_ID. Keep every dataset in the same location (US)
-- so cross-dataset joins never fail with a location mismatch.
CREATE SCHEMA IF NOT EXISTS `YOUR_GCP_PROJECT_ID.raw`
  OPTIONS (location = 'US', description = 'Medallion: raw landing');
CREATE SCHEMA IF NOT EXISTS `YOUR_GCP_PROJECT_ID.staging`
  OPTIONS (location = 'US', description = 'Medallion: cleaned staging views');
CREATE SCHEMA IF NOT EXISTS `YOUR_GCP_PROJECT_ID.marts`
  OPTIONS (location = 'US', description = 'Medallion: star-schema marts');
CREATE SCHEMA IF NOT EXISTS `YOUR_GCP_PROJECT_ID.snapshots`
  OPTIONS (location = 'US', description = 'dbt snapshot history');
