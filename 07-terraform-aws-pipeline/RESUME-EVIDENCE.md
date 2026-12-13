# Resume Evidence — Terraform AWS Data Pipeline

Truthful, project-scoped wording for resumes, profiles, and application forms. Everything below describes a portfolio project, not production Terraform work.

---

## Resume bullet(s)

Use one or two; keep the word "project" or equivalent so the scope is honest.

- Built a Terraform AWS data-pipeline project (S3 data-lake zones, Glue PySpark ETL, Redshift Serverless) across four reusable modules with least-privilege IAM, provider pinning, and remote-state-ready configuration; ran the full init/fmt/validate/plan/apply/destroy cycle against local moto AWS emulation (29 resources applied and destroyed; Redshift Serverless plan-only, unsupported by moto) — project-based, not production AWS.
- Provisioned an AWS analytics stack as code in Terraform — versioned/encrypted S3 buckets with lifecycle rules, a Glue job writing partitioned Parquet, and Redshift Serverless at minimum base capacity — with cost guardrails and a full runbook for apply/destroy.

Shorter variant (skills-forward):

- Terraform project: modular AWS pipeline (S3, Glue, Redshift Serverless, IAM) with least-privilege policies, tagging strategy, and S3-backend remote state design.

## Where it fits

- **Projects section** (or "Independent Projects") — this is project work and should be labeled as such.
- **Skills line:** Terraform (project-based) may be listed under Infrastructure/IaC with the qualifier intact. Do not list it as a production skill.
- The AWS services in this project (S3, Glue, Redshift) are already production skills from Capital One / Kaiser Permanente — this project adds the IaC layer on top of them, which is exactly how to talk about it.

## Honest form-answer bands

| Question | Answer |
|---|---|
| Years of Terraform experience | **Under 1 year, project-based** (portfolio project; no production Terraform) |
| Terraform proficiency | Working knowledge: modules, variables, state, plan/apply workflow, IAM policy authoring — demonstrated in a public repo |
| AWS data services (S3, Glue, EMR, Redshift) | **~1 year production** (Capital One) plus project work; Kaiser Permanente adds adjacent data-platform experience |
| Infrastructure as Code generally | Project-based (Terraform); production exposure to cloud-provisioned infrastructure as a consumer |
| CI/CD for infrastructure | Familiar with the pattern (plan-on-PR, apply-on-merge, OIDC); not yet run in production |

If a form forces a single number for Terraform, use **0–1 years** / "less than 1 year" — never round up to a production claim.

## Interview framing (one breath)

> "Production AWS is my background — S3, Glue, EMR, Redshift at Capital One and Kaiser. Terraform was my gap, so I built a full pipeline as code: four modules, least-privilege IAM scoped to the buckets the stack creates, pinned providers, remote-state design, validated and documented. I can walk through every choice, including what I would change for production."

## Evidence links to attach

- GitHub repo: `adhocpra` — this project (README "Verified run" carries architecture, IaC practices, and the real Dec 12, 2026 moto-emulation init/fmt/validate/plan/apply/destroy evidence).
- After the first AWS run: add the captured `plan` summary, `terraform output`, Glue run evidence, and destroy confirmation per RUNBOOK.md §12.

## What NOT to claim

- No production Terraform ownership, no team IaC platform work, no multi-account landing-zone experience.
- No production AWS `apply` claim: the Dec 12, 2026 run was against local moto emulation only (29 resources applied/verified/destroyed; Redshift Serverless namespace + workgroup plan-only because moto returns HTTP 500 for that API). Real-AWS execution remains runbook-only and must be described that way.
- The Redshift/Glue/S3 services here are the same services used in production, but this stack itself is a personal project — keep the two claims separate.
