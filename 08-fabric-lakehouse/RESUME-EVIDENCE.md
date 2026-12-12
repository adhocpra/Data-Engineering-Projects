# Resume Evidence — Microsoft Fabric Lakehouse Project

**Author:** Pravat Adhikari (GitHub: adhocpra)
**Use only after completing the RUNBOOK run.** Replace bracketed values with your captured `RUN-RESULTS.md` numbers. Until the run is done, describe the project as "code-complete; runbook-verified" (portfolio) and do not put run metrics on the resume.

## Project-scoped bullets (truthful, post-run)

Pick 2–3; keep numbers exactly as captured:

- Built a Microsoft Fabric medallion lakehouse (OneLake, Delta, PySpark notebooks) for synthetic healthcare claims data — bronze landing with ingest metadata, silver type enforcement/dedup/DQ gates with quarantine, gold star schema feeding a Power BI Direct Lake semantic model.
- Orchestrated the lakehouse with Data Factory in Fabric (Copy + dependency-ordered notebook activities) and validated quality with Spark SQL and T-SQL checks on the SQL analytics endpoint; silver quarantined [N] invalid records across [N] named failure reasons.
- Modelled a Direct Lake semantic model over gold Delta tables with [6] DAX measures (denial rate, paid-to-billed ratio, avg paid per encounter) and a 4-page report, including a data-quality page surfacing quarantine metrics.
- Ported production ADF/Synapse medallion patterns to Fabric (OneLake shortcuts for ADLS Gen2 landing, Delta dedup/MERGE patterns from Databricks) and documented the Synapse/ADF → Fabric mapping for team adoption.

**Skills line (project-scoped):** Microsoft Fabric (Lakehouse, OneLake, Data Factory, Direct Lake) — project-based; Delta Lake; PySpark; Power BI/DAX (project). Keep Snowflake/Kafka/Terraform/Kubernetes/GCP off the resume per standing rules — this project evidences Fabric only.

## Honest form-answer bands

| Question | Answer |
|---|---|
| Microsoft Fabric experience | **Under 1 year, project-based** (portfolio lakehouse built and run on Fabric trial; no production Fabric claim) |
| Azure data services (ADF, Synapse, ADLS) | **Production experience** — Kaiser Permanente (ADF/Synapse pipelines, regulated healthcare reporting) |
| Databricks / PySpark / Delta | Production experience — Capital One (PySpark/Databricks pipelines) |
| Power BI | Project + reporting experience per canonical resume (Tableau/Power BI on DA track); Fabric Direct Lake specifically: project-based |
| "Have you used Fabric in production?" | **No** — answer plainly, then bridge: "Production ADF/Synapse/Databricks; Fabric lakehouse built end-to-end as a portfolio project porting those patterns." |

## What not to claim

- No production Fabric workloads, no HIPAA/PHI on Fabric (synthetic data only), no enterprise capacity management, no Fabric certifications.
- No live-run metrics you didn't capture in `RUN-RESULTS.md`.
- Don't list Fabric in a "certifications" field — there is no certification; Databricks Academy completions likewise remain completions, not certifications.

## Interview one-liner

"I run ADF/Synapse and Databricks in production; Fabric converges that stack onto OneLake, so I rebuilt my medallion pattern on Fabric — notebooks, Data Factory, shortcuts, Direct Lake — to prove the port end to end."
