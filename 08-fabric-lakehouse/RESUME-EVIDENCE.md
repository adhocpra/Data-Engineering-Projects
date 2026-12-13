# Resume Evidence — Microsoft Fabric Lakehouse Project

**Author:** Pravat Adhikari (GitHub: adhocpra)

## Current state (2026-12-12): local run verified, Fabric run pending account

A **local Delta Lake emulation of the Fabric design — Fabric trial run pending account** was executed and verified on 2026-12-12 (`LOCAL-RUN-RESULTS.md`): bronze 123/8,040/7,962 → silver 120/7,920/7,949, quarantine 11 claims + 80 encounters with named reasons, gold fact 7,949, DQ checks 11/11 PASS, Delta time travel verified. **Microsoft Fabric was not executed** — the trial requires a Microsoft work/school account sign-in.

**Truthful skill line NOW (before the Fabric trial run):**
`Microsoft Fabric medallion design (OneLake, Lakehouse, Data Factory, Direct Lake) — designed and runbook-verified, verified locally on Delta Lake; Fabric trial run pending`

**Honest call:** hold the plain "Microsoft Fabric — project-based" skill claim until the RUNBOOK trial run is done. The design + local Delta emulation line above is defensible today; claiming Fabric hands-on before signing into Fabric is not.

**Use the bullets below only after completing the RUNBOOK run.** Replace bracketed values with your captured `RUN-RESULTS.md` numbers. Until then, describe the project as above and use only the local-run metrics, labelled as local.

## Project-scoped bullets (truthful, post-Fabric-run)

Pick 2–3; keep numbers exactly as captured:

- Built a Microsoft Fabric medallion lakehouse (OneLake, Delta, PySpark notebooks) for synthetic healthcare claims data — bronze landing with ingest metadata, silver type enforcement/dedup/DQ gates with quarantine, gold star schema feeding a Power BI Direct Lake semantic model.
- Orchestrated the lakehouse with Data Factory in Fabric (Copy + dependency-ordered notebook activities) and validated quality with Spark SQL and T-SQL checks on the SQL analytics endpoint; silver quarantined [N] invalid records across [N] named failure reasons.
- Modelled a Direct Lake semantic model over gold Delta tables with [6] DAX measures (denial rate, paid-to-billed ratio, avg paid per encounter) and a 4-page report, including a data-quality page surfacing quarantine metrics.
- Ported production ADF/Synapse medallion patterns to Fabric (OneLake shortcuts for ADLS Gen2 landing, Delta dedup/MERGE patterns from Databricks) and documented the Synapse/ADF → Fabric mapping for team adoption.

**Skills line (project-scoped, post-Fabric-run only):** Microsoft Fabric (Lakehouse, OneLake, Data Factory, Direct Lake) — project-based; Delta Lake; PySpark; Power BI/DAX (project).

## Honest form-answer bands

| Question | Answer |
|---|---|
| Microsoft Fabric experience | **Now:** design + local Delta Lake emulation only, Fabric trial run pending work/school account — do not claim hands-on Fabric yet. **After RUNBOOK run:** under 1 year, project-based (portfolio lakehouse built and run on Fabric trial; no production Fabric claim) |
| Azure data services (ADF, Synapse, ADLS) | **Production experience** — Kaiser Permanente (ADF/Synapse pipelines, regulated healthcare reporting) |
| Databricks / PySpark / Delta | Production experience — Capital One (PySpark/Databricks pipelines) |
| Power BI | Project + reporting experience per canonical resume (Tableau/Power BI on DA track); Fabric Direct Lake specifically: project-based |
| "Have you used Fabric in production?" | **No** — answer plainly, then bridge: "Production ADF/Synapse/Databricks; Fabric medallion designed and verified locally on Delta Lake, trial run pending account." (After the trial run: "Fabric lakehouse built end-to-end as a portfolio project porting those patterns.") |

## What not to claim

- No production Fabric workloads, no HIPAA/PHI on Fabric (synthetic data only), no enterprise capacity management, no Fabric certifications.
- No Fabric hands-on claim before the trial run; local metrics must stay labelled "local Delta Lake emulation".
- No live-run metrics you didn't capture in `RUN-RESULTS.md`.
- Don't list Fabric in a "certifications" field — there is no certification; Databricks Academy completions likewise remain completions, not certifications.

## Interview one-liner

"Now: "I run ADF/Synapse and Databricks in production; Fabric converges that stack onto OneLake, so I designed the medallion port — notebooks, Data Factory, shortcuts, Direct Lake — and verified the logic end to end locally on Delta Lake while the Fabric trial run waits on a work/school account."
After the trial run: "…so I rebuilt my medallion pattern on Fabric — notebooks, Data Factory, shortcuts, Direct Lake — to prove the port end to end.""
