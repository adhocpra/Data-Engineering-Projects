# Interview Prep — Terraform & IaC

Questions a hiring manager or senior engineer is likely to ask about Terraform, answered from this project. The honest frame throughout: **my production AWS experience (S3, Glue, EMR, Redshift at Capital One and Kaiser Permanente) is real; my Terraform experience is this project, built to provision those same services as code.** I do not claim production Terraform experience — I claim I can read, write, validate, and reason about it, and this repo is the evidence.

---

## 1. "Walk me through how Terraform works."

Terraform is declarative infrastructure as code. You describe the desired end state in HCL; Terraform builds a dependency graph from your resources and modules, compares it against the state file (its record of what it manages), and produces a plan — create, update, or delete — to converge reality with the config. Providers are plugins that translate resources into API calls for a platform (here, `hashicorp/aws`). In this project, `terraform plan` shows 26 resources to add across four modules; `apply` executes that plan in dependency order — buckets first, then the IAM policies scoped to their ARNs, then the Glue job that references both.

## 2. "What is state, and why does it matter?"

State (`terraform.tfstate`) is Terraform's mapping between config and real resource IDs, plus metadata like dependencies. Without it, Terraform cannot know what it owns or detect drift. It matters operationally because: (a) it can contain sensitive values in plain text, so it must never be committed — this repo git-ignores `*.tfstate*` and supplies the Redshift password via a `sensitive` variable; (b) concurrent applies against one state can corrupt it, which is why remote state with locking (S3 + DynamoDB) is the team standard — the backend block is in `versions.tf`, commented, with migration steps in the runbook; (c) losing state orphans resources, which is what `terraform import` exists to fix.

## 3. "Local state vs. remote state — when would you move?"

Local state is fine for solo learning and this project's default: `terraform init -backend=false` and `validate` work anywhere, and a first plan needs no pre-created backend. I would move to remote state the moment a second person or a CI pipeline applies, or the infrastructure matters enough that losing a laptop would hurt. The migration is mechanical: create the versioned S3 bucket and DynamoDB lock table, uncomment the backend block, `terraform init -migrate-state`. The S3 backend gives versioning (state history/rollback), encryption, and locking so two applies cannot interleave.

## 4. "How do modules work, and how did you structure yours?"

A module is a reusable package of resources with typed input variables and outputs — a function for infrastructure. Mine are split by concern: `s3` (data-lake zones), `iam` (roles/policies), `glue` (job + script upload + logs + optional schedule), `redshift` (namespace + workgroup). The root module only wires them: bucket ARNs from `s3` feed the IAM policies, the Glue role ARN from `iam` feeds the job. Each module can be reasoned about, validated, and reused independently — e.g. the `s3` module's `for_each` bucket pattern would drop into any data-lake stack. The interface discipline matters: modules expose outputs, never reach into each other's resources.

## 5. "Workspaces vs. separate directories/environments?"

Workspaces share one config and one backend with multiple state files — handy for ephemeral copies (a PR preview stack), risky for prod because one config change or one mistaken `apply` in the wrong workspace touches everything, and workspace differences tend to leak in as `terraform.workspace` conditionals. Separate directories (or separate root configs per environment sharing modules) give blast-radius isolation: dev and prod have different state, different backends, and can pin different module versions. For this project I used an `environment` variable with validation (`dev`/`staging`/`prod`) feeding names and tags — the module structure already supports splitting into per-environment roots later without rewriting resources.

## 6. "What is drift, and how do you handle it?"

Drift is when real infrastructure diverges from config — someone clicks in the console, an autoscaler changes a value, a resource is deleted manually. `terraform plan` surfaces it: the refresh step reads live resources and diffs them against state/config. Handling depends on intent: if the change was a mistake, `apply` converges back to config; if it was intentional, update the config to match and then apply so code stays the source of truth. The discipline is: never let console edits live outside code. In my AWS production work the infrastructure was managed for me, so drift was someone else's pager — this project is where I practice keeping code authoritative.

## 7. "How do you import existing resources?"

Two routes: `terraform import <resource> <id>` (older, imperative) or declarative `import` blocks (Terraform ≥ 1.5), which I prefer because the import itself is reviewed in a plan. The workflow: write the resource config to match the live resource as closely as you can, add the import block, run `plan` — it should show the import plus any config-vs-live differences — reconcile differences by fixing config (not by applying changes you did not intend), then apply and remove the import block. This is how I would bring the hand-provisioned buckets from a legacy pipeline under management without recreating them.

## 8. "How do you handle secrets and sensitive values?"

Layers: (1) mark variables/outputs `sensitive = true` so values are redacted from CLI output — the Redshift admin password here; (2) inject via environment (`TF_VAR_...`) or a secrets manager, never commit them — `terraform.tfvars` is git-ignored and only the `.example` file is tracked; (3) remember state still stores values in plain text, so remote state must be encrypted and access-controlled; (4) prefer not managing the secret in Terraform at all where possible — e.g. letting Redshift manage the admin password in Secrets Manager, or IAM roles instead of static keys. This stack uses IAM roles for Glue and Redshift precisely so no credentials exist in code.

## 9. "Plan vs. apply — what is your workflow?"

`plan` is a dry run: it refreshes state, computes the diff, and shows exactly what will change. I always save it (`terraform plan -out=tfplan`) and review the resource-level changes — especially destroys and replacements, which are where outages hide — then `apply tfplan` so what executes is exactly what I reviewed, not a re-computed plan. In CI the same flow becomes: plan on pull request (posted for review), apply on merge with an approval gate. `terraform validate` and `fmt -check` run before plan as cheap static gates — both are in this repo's README with real output.

## 10. "How do you pin providers and handle upgrades?"

Pin in two places: version constraints in `versions.tf` (`aws ~> 5.0`, Terraform `>= 1.5.0`) and the committed `.terraform.lock.hcl`, which records the exact provider build and hashes so every machine and CI run resolves identically. Upgrades are deliberate: bump the constraint, `terraform init -upgrade`, read the provider changelog for breaking changes, and review the plan carefully — provider majors can change resource schemas and force replacements. The lock file is why this project resolved AWS provider v5.100.0 reproducibly.

## 11. "Explain your IAM design. Why not just use managed policies?"

Managed policies like `AmazonS3FullAccess` are convenient and dangerous: they grant every action on every bucket. My policies are generated from `aws_iam_policy_document` and scoped to the ARNs this stack creates. The Glue role can read raw + scripts, write curated, and write Glue logs — it cannot touch another team's bucket or any IAM API. The Redshift role is read-only on curated. The optional scheduler role can call `glue:StartJobRun` on exactly one job ARN. Least privilege is also a blast-radius argument: if the Glue job were compromised, the credentials it holds cannot exfiltrate unrelated data. This mirrors how I worked in production AWS — the roles existed there too; here I author them.

## 12. "How would you run Terraform in CI/CD?"

Pull request → `fmt -check`, `validate`, and `plan` (with the plan posted as a PR comment); merge to main → `apply` of the saved plan behind a manual approval for prod. CI authenticates to AWS via OIDC federation into a scoped IAM role — no long-lived access keys in CI secrets. State lives in the S3 backend with DynamoDB locking so CI and humans serialize. Policy checks (e.g. OPA/Checkov/tfsec) can gate the PR on things like public buckets or unencrypted storage — this project's S3 module already passes those by construction (public-access block, SSE, versioning on every bucket).

## 13. "count vs. for_each — which and why?"

`for_each` over a map, almost always. With `count`, instances are addressed by index, so removing a middle element renumbers everything after it and Terraform plans to destroy/recreate unrelated resources. `for_each` addresses by key (`aws_s3_bucket.this["raw"]`), so adding or removing a zone touches only that zone. This project's S3 module is the example: three buckets, versioning, encryption, and public-access blocks all keyed by zone name. I use `count` only for the boolean on/off pattern — the optional EventBridge schedule uses `count = var.enable_schedule ? 1 : 0`, where index identity does not matter.

## 14. "What happens if apply fails halfway?"

Terraform persists state incrementally as resources are created, so a failed apply leaves state accurately reflecting what exists — re-running `plan` shows only the remaining work, and you fix the cause and apply again. The failure modes to respect: a resource created in AWS but not yet recorded (rare, usually a crash mid-write — refresh/import reconciles it), and replacements that destroy before creating (mitigated with `create_before_destroy` where downtime matters). The practical habit: read the error, fix config or permissions, re-plan, re-apply — never hand-delete in the console to "help," that manufactures drift.

## 15. "What would you change to make this production-grade?"

Honest list, in priority order: (1) remote state with locking and a separate state per environment; (2) private subnets from a VPC module instead of default-VPC lookups, and a security group that only allows the BI tool's egress; (3) Redshift admin password managed by Secrets Manager (`manage_admin_password`) instead of a variable; (4) KMS customer-managed keys for S3 and Redshift instead of AES-256 defaults; (5) CI/CD with OIDC, plan-on-PR, and policy checks; (6) data-quality alerting on the Glue job (CloudWatch alarms on failure, row-count checks) — in production at Capital One the pipeline's value was the validation gates, and IaC should provision the alarms alongside the job; (7) module versioning via git tags once other teams consume these modules.

---

## One-line positioning (use verbatim if useful)

> "My production data engineering is AWS and Databricks — S3, Glue, EMR, Redshift. Terraform is newer for me: I built a complete pipeline as code — S3 lake zones, least-privilege IAM, Glue, Redshift Serverless, modular and validated — to close that gap deliberately, and I can walk through every design decision in it."
