# OneLake Shortcut Guide — ADLS Gen2 → Lakehouse

**Author:** Pravat Adhikari (GitHub: adhocpra)

A **shortcut** makes external data appear inside OneLake *without copying it*. For this project, shortcut an ADLS Gen2 container (where raw CSVs land, as in a production ADF pattern) into the lakehouse Files area, so notebooks read it as if it were local.

## What needs your Azure account

- An Azure subscription with a **Storage account (ADLS Gen2, hierarchical namespace on)** and a container, e.g. `landing`.
- Permission to create a Fabric connection: you need at least **Storage Blob Data Reader** on the container (or a SAS / account key for the connection — prefer Entra ID / managed identity in production).
- Fabric workspace access (Contributor or higher) on the trial capacity.

> Trial-only path: if you don't want to provision Azure storage for the portfolio run, skip the shortcut and upload CSVs directly to `Files/bronze/...` (RUNBOOK step 4). The notebooks read the same paths either way — document which path you used. Do the shortcut once if you can: it is a favourite Fabric interview topic.

## Steps

1. **Azure side:** create storage account `stfabricportfolio<unique>` (ADLS Gen2), container `landing`. Upload `providers.csv`, `encounters.csv`, `claims.csv` to `landing/healthcare/`. Note the storage account's **DFS endpoint**: `https://<account>.dfs.core.windows.net`.
2. **Fabric side:** open lakehouse `lh_healthcare_medallion` → **Files** → **… → New shortcut → Azure Data Lake Storage Gen2**.
3. **Connection:** create/select a connection to the DFS endpoint; authenticate with your Entra ID (organizational account) — grant it Storage Blob Data Reader on the container in Azure IAM if prompted.
4. **Path:** container `landing`, subpath `healthcare`. Name the shortcut `adls_landing` under `Files/bronze/` so notebook paths become `/lakehouse/default/Files/bronze/adls_landing/claims.csv` (adjust `DATASETS` paths in `01_ingest_bronze.py` accordingly, or shortcut per-dataset folders to match the existing paths exactly).
5. **Verify:** in a notebook cell: `display(notebookutils.fs.ls("/lakehouse/default/Files/bronze/adls_landing"))` — the three CSVs should list. Run `01_ingest_bronze` and confirm bronze row counts.
6. **Screenshot** the shortcut in the lakehouse explorer (shortcut icon) for the portfolio.

## Shortcut vs Copy (interview answer)

- **Shortcut = virtualize:** zero-copy, always current, no duplicate storage; reads go to ADLS at query time; subject to ADLS availability/permissions.
- **Copy (Data Factory) = materialize:** lands an immutable bronze copy with ingest metadata — better for audit/replay and for insulating silver/gold from source changes.
- This project uses both patterns deliberately: shortcut for landing visibility, Copy + bronze Delta for the governed medallion flow. In production healthcare, bronze immutability usually wins for regulated data; shortcuts shine for cross-workspace sharing and reference data.

## Governance notes

- Shortcuts respect the underlying storage permissions via the connection identity — they do not bypass ADLS ACLs.
- Deleting a shortcut deletes the pointer, not the ADLS data.
- OneLake security / workspace roles still govern who can see the shortcut in Fabric.
