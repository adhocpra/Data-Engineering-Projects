# Resume Evidence Note — Snowflake Project

What can truthfully go on tailored resumes and application forms **after** the project has been run end-to-end. Nothing here may be used before the run is complete and verified (screenshots/metrics captured per RUNBOOK.md Step 9).

---

## Truthful resume bullets (project-scoped)

Use in a Projects section or anchored in the summary/skills of Snowflake-targeted tailored resumes. Keep the word "project" — never present this as production/employer work.

**Primary bullet:**
> Built an end-to-end Snowflake medallion pipeline (healthcare claims project): staged file ingestion with `COPY INTO`, CDC incremental loads via streams + tasks + `MERGE`, dbt staging/curated models with data-quality tests, a dynamic table for monthly aggregates, and least-privilege RBAC with resource-monitor cost guardrails.

**Supporting bullets (pick per JD):**
> Modeled a star schema on Snowflake (member/provider dimensions, claims fact clustered by service month) with shift-left validation — boundary DQ checks and a quarantine view that flag invalid records before they reach curated models.

> Implemented Snowflake platform features hands-on: zero-copy cloning for dev/test, Time Travel point-in-time recovery, `VARIANT` semi-structured JSON ingestion and flattening, and warehouse cost controls (auto-suspend, resource monitors).

> Ported Databricks medallion patterns to Snowflake (Delta → native tables, Auto Loader → Snowpipe/`COPY INTO` + streams, Unity Catalog → RBAC), documenting a Databricks→Snowflake mapping for each pattern.

**Skills line addition (only after the run):**
> Snowflake (stages, `COPY INTO`, streams & tasks, dynamic tables, Time Travel, zero-copy cloning, RBAC) — project-based

---

## Honest form-answer bands

| Question | Answer |
|---|---|
| Snowflake experience? | **Yes — project-based, under 1 year** (end-to-end medallion pipeline: ingestion, streams/tasks, dbt, DQ, RBAC, cloning/Time Travel) |
| Snowflake years band (if forced) | **Less than 1 year** / "0–1 years, project experience" |
| Production Snowflake experience? | **No** — production depth is Databricks (3+ years) and Redshift; Snowflake is hands-on project work |
| Cloud data warehousing (general)? | **3–5 years** (Databricks/Delta + Redshift in production) |
| dbt on Snowflake? | **Yes — project-based** (dbt in production on Databricks/Redshift; Snowflake target in this project) |
| Snowpipe? | **Familiar / documented pattern** — project used internal-stage `COPY INTO`; Snowpipe auto-ingest designed and documented, not run against a live bucket |
| Data modeling / ELT? | **3–5 years** (production medallion + dimensional modeling; Snowflake star schema in project) |

**Interview bridge sentence:**
> "My production warehousing depth is Databricks and Redshift. I built a complete Snowflake medallion pipeline as a project — ingestion, CDC streams and tasks, dbt models with tests, dynamic tables, RBAC, cloning and Time Travel — specifically to port those patterns, so I can work in Snowflake's model from hands-on experience and map every concept to what I run in production."

---

## Guardrails

- Do not add Snowflake to the canonical resume skills until the project run is complete; tailored resumes for Snowflake JDs may then carry the project-scoped bullet above.
- Never answer "3+ years Snowflake" or claim production Snowflake work — the honest band is project-based, under 1 year, with 3+ years of adjacent production Databricks/Redshift.
- If a form offers only "No experience / Some experience / Expert," choose **Some experience** (project-based) once the run is done.
- Keep the GitHub repo public and linked from the resume/portfolio so the claim is verifiable.
