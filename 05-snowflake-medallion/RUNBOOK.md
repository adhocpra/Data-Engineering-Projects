# Runbook — Healthcare Claims Medallion Pipeline on Snowflake

Total time: about 2 hours including the trial signup. Everything runs in Snowsight (the web UI) plus a local Python + dbt install. No cloud credentials needed.

---

## Step 0 — Create the Snowflake trial (10 min)

1. Go to snowflake.com → **Start for free**.
2. Sign up with your email. You will set:
   - **Username + password** — your choice; save them in your password manager.
   - **Edition: Enterprise** — gives you up to 90-day Time Travel and multi-cluster options to explore; the trial includes $400 in credits for 30 days.
   - **Cloud provider: AWS**.
   - **Region:** pick the closest US region (e.g., US East (N. Virginia) or US West (Oregon)).
3. Activate via the email link, then sign in. You land in **Snowsight**.
4. Note your **account locator** (bottom-left account menu → account details, looks like `ab12345.us-east-1`). You need it for dbt.

> Trial credits: the $400 trial pool is generous for this project (expect well under $5 of usage). The resource monitor in `01_setup.sql` caps the project warehouse at 50 credits/month regardless.

## Step 1 — Generate the data (2 min)

```bash
cd data
python3 generate_data.py
```

Expected output: `members.csv` (500), `providers.csv` (80), `claims.csv` (5,003), `claims_batch2.csv` (400), `claim_events.json` (2,000).

## Step 2 — Setup (5 min)

In Snowsight: **Projects → Worksheets → + Worksheet**. Paste and run each file in order. Use **Run All** (or Ctrl/Cmd + Enter per statement).

1. Run `sql/01_setup.sql` — creates roles, warehouse, resource monitor, database, schemas. The last line switches you to `DEVELOPER_ROLE`. Expected: "Setup complete…" and no errors. (The role grants use `CURRENT_USER()`, so they attach to your trial user automatically.)
2. Run `sql/02_ddl.sql` — file formats, internal stage, RAW tables.

## Step 3 — Upload files to the stage (5 min)

**UI route:** Data → Databases → `HEALTHCARE_DB` → `RAW` → Stages → `RAW_STAGE` → **+ Files** → select `members.csv`, `providers.csv`, `claims.csv`, `claim_events.json` → Upload.

**SnowSQL route** (if you prefer the CLI):

```sql
PUT file://<local-path>/members.csv @HEALTHCARE_DB.RAW.RAW_STAGE AUTO_COMPRESS=FALSE;
PUT file://<local-path>/providers.csv @HEALTHCARE_DB.RAW.RAW_STAGE AUTO_COMPRESS=FALSE;
PUT file://<local-path>/claims.csv @HEALTHCARE_DB.RAW.RAW_STAGE AUTO_COMPRESS=FALSE;
PUT file://<local-path>/claim_events.json @HEALTHCARE_DB.RAW.RAW_STAGE AUTO_COMPRESS=FALSE;
```

## Step 4 — Load (5 min)

Run `sql/03_load.sql`. Verify:

- `LIST @RAW_STAGE` shows 4 files.
- Row counts: 500 / 80 / 5,003 / 2,000.
- The VARIANT peek returns flattened event fields.

**Screenshot 1:** the row-count result grid.

## Step 5 — Incremental demo: streams + tasks (15 min)

1. Run `sql/04_streams_tasks.sql`. Expected: staging seeded with 5,000 rows (5,003 minus 3 duplicates).
2. Upload `claims_batch2.csv` to the stage (same method as Step 3).
3. Uncomment and run the demo block at the bottom of `04_streams_tasks.sql`:
   - `COPY INTO` loads batch 2 → `SYSTEM$STREAM_HAS_DATA` returns `true`.
   - `EXECUTE TASK STAGING.TASK_MERGE_CLAIMS;` fires the merge immediately.
   - Staging count grows by 400 → **5,400**.
4. Optionally wait 5 minutes after a second small load to see the schedule fire on its own; check `TASK_HISTORY`.

**Screenshot 2:** task history showing a successful merge run + the 5,400 count.

## Step 6 — Data-quality checks (5 min)

Run `sql/05_dq_checks.sql`. Expected on the initial load:

- FAIL: `no_duplicate_claim_ids` (3), `claims_have_member_id` (2), `billed_amount_non_negative` (1), `paid_not_greater_than_billed` (1), `service_date_not_in_future` (1), `claims_provider_exists` (1).
- PASS: member existence (for non-null IDs), status values, date parseability, event keys.
- Quarantine view: 6 rows grouped by reason.

These FAILs are the point — the generator planted the defects and the checks catch them before curated models ever see the rows.

**Screenshot 3:** the check results grid (PASS/FAIL) + quarantine summary.

## Step 7 — Dynamic table + clone/Time Travel (10 min)

1. Run `sql/06_dynamic_table.sql`. Check the refresh history shows a completed initial refresh and the monthly aggregate returns rows. Suspend the dynamic table afterward if you want zero background refreshes (command is in the file).
2. Run `sql/07_clone_timetravel.sql` top to bottom:
   - Clone creates instantly with identical counts.
   - The bad `UPDATE` removes DENIED rows; the `AT (OFFSET => -300)` query brings them back; the recovery table restores them; `DROP` + `UNDROP` round-trips the dev table.

**Screenshot 4:** Time Travel query showing DENIED rows restored.
**Screenshot 5:** clone row-count parity.

## Step 8 — dbt (30 min)

```bash
python3 -m venv ~/.venvs/dbt && source ~/.venvs/dbt/bin/activate
pip install dbt-snowflake
mkdir -p ~/.dbt
cp dbt_project/profiles.yml.example ~/.dbt/profiles.yml
# edit ~/.dbt/profiles.yml: account locator, username, password
cd dbt_project
dbt debug        # connection test — must be all green
dbt build        # runs models + tests
dbt docs generate && dbt docs serve   # optional: lineage graph
```

Expected: 8 models built (4 staging views, 4 curated tables), all tests passing (unique/not_null/relationships/accepted_values), source freshness check available via `dbt source freshness`.

**Screenshot 6:** `dbt build` success summary (or the docs lineage graph).

## Step 9 — Capture metrics for the README (10 min)

Run these and paste results into the README "Results" section:

```sql
-- Credits used by the project warehouse
SELECT WAREHOUSE_NAME,
       SUM(CREDITS_USED) AS credits_used
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE WAREHOUSE_NAME = 'HEALTHCARE_WH'
  AND START_TIME >= DATEADD(DAY, -7, CURRENT_TIMESTAMP())
GROUP BY WAREHOUSE_NAME;

-- Storage by table (shows clone sharing: dev clone adds ~0 bytes)
SELECT TABLE_NAME, ACTIVE_BYTES, TIME_TRAVEL_BYTES
FROM SNOWFLAKE.ACCOUNT_USAGE.TABLE_STORAGE_METRICS
WHERE TABLE_CATALOG = 'HEALTHCARE_DB'
ORDER BY ACTIVE_BYTES DESC;

-- Curated headline numbers
SELECT COUNT(*) AS valid_claims, SUM(paid_amount) AS total_paid
FROM HEALTHCARE_DB.CURATED.FCT_CLAIMS;
```

Save screenshots under `docs/screenshots/` with the names used in the README.

## Step 10 — Park the project safely (2 min)

```sql
ALTER WAREHOUSE HEALTHCARE_WH SUSPEND;
ALTER DYNAMIC TABLE HEALTHCARE_DB.CURATED.DT_CLAIMS_MONTHLY SUSPEND;
ALTER TASK HEALTHCARE_DB.STAGING.TASK_MERGE_CLAIMS SUSPEND;
```

Auto-suspend (60s) already protects you; these commands make it explicit. Resume the task/dynamic table only when demoing. Full cleanup: `sql/08_teardown.sql`.

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Insufficient privileges` running 01_setup.sql | Make sure the worksheet role is `ACCOUNTADMIN` (top-right role selector) for Step 2. |
| `COPY INTO` loads 0 rows | The file name on the stage may have a `.gz` suffix if uploaded with compression — check `LIST @RAW_STAGE` and match the path in the `COPY` (or re-upload with `AUTO_COMPRESS=FALSE`). Also confirm `SKIP_HEADER` isn't eating a data-only file. |
| Re-running `COPY INTO` loads 0 rows | Expected: Snowflake skips files already loaded (64-day load history). Add `FORCE = TRUE` only if you truly want a reload — it will duplicate rows in RAW (by design, bronze is append-only; dedupe happens in silver). |
| Stream shows no data after batch-2 load | The stream was created before the load (correct order in the file). Confirm the `COPY` actually inserted rows and that you didn't already consume the stream with a manual `SELECT` from it — reading a stream in a DML statement advances its offset. |
| Task never fires | Tasks are created suspended; `04_streams_tasks.sql` resumes it. Check `SHOW TASKS` state = `started`, and that the warehouse can auto-resume. |
| dbt `dbt debug` fails on account | Account locator format: `<locator>.<region>` (e.g., `ab12345.us-east-1`) — no `https://`, no `.snowflakecomputing.com`. |
| dbt test `relationships` fails | Means a valid claim references a member/provider missing from dims — check `stg_claims.is_valid` logic ran (run `dbt build` fully, not just `dbt run`). |
| Dynamic table refresh error | Dynamic tables need the warehouse running; check refresh history output in `06_dynamic_table.sql`. On very new trials, wait a minute and re-check. |
| Time Travel `AT (OFFSET => -300)` returns current data | Run the demo statements in sequence without long pauses; the offset is relative to when you query. If you edited the dev clone more than 5 minutes before querying, increase the offset (e.g., `-1800`). |
| Credits draining unexpectedly | Something is keeping the warehouse busy: check for a resumed task/dynamic table (`SHOW TASKS`, dynamic table state) and suspend per Step 10. |
