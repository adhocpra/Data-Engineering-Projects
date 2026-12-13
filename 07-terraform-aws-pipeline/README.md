# Terraform AWS Data Pipeline

**Author:** Pravat Adhikari ([@adhocpra](https://github.com/adhocpra)) · Data Engineer

A complete AWS data pipeline provisioned entirely with Terraform: S3 data-lake zones, least-privilege IAM, a Glue PySpark ETL job, and Redshift Serverless for SQL analytics — composed from reusable modules with pinned providers, variables, tagging, and remote-state-ready configuration.

I built this project to close a specific gap: I have production AWS data experience (S3, Glue, EMR, Redshift) from my roles at Capital One and Kaiser Permanente, but that infrastructure was provisioned for me. This project is where I provision it myself, as code.

---

## Architecture

```mermaid
flowchart LR
    subgraph Landing["Landing"]
        SRC["Source systems<br/>(CSV / JSON events)"]
    end

    subgraph Lake["S3 data lake (Terraform: modules/s3)"]
        RAW["raw bucket<br/>versioning · SSE · lifecycle"]
        SCR["scripts bucket<br/>Glue PySpark script"]
        CUR["curated bucket<br/>Parquet, partitioned by event_date"]
    end

    subgraph Compute["Compute"]
        GLUE["AWS Glue job<br/>PySpark · G.1X x2<br/>modules/glue"]
        EB["EventBridge schedule<br/>(optional, off by default)"]
        CW["CloudWatch Logs<br/>14-day retention"]
    end

    subgraph Serve["Serving"]
        RS["Redshift Serverless<br/>namespace + workgroup<br/>8 RPU base capacity"]
    end

    SRC -->|"upload events/"| RAW
    EB -.->|"glue:StartJobRun"| GLUE
    SCR -->|"script_location"| GLUE
    RAW -->|"read: quality gates,<br/>dedupe, derive event_date"| GLUE
    GLUE -->|"write Parquet"| CUR
    GLUE --> CW
    CUR -->|"COPY / external read<br/>via read-only IAM role"| RS
```

**Data flow:** event files land in the raw bucket → the Glue job reads them with an explicit schema, applies data-quality gates (required fields, valid event types, deduplication on `event_id`, non-negative amounts), derives `event_date`, and writes partitioned Parquet to the curated bucket → Redshift Serverless reads the curated zone through a read-only IAM role.

---

## Modules

| Module | Path | What it creates |
|---|---|---|
| `s3` | [`modules/s3`](modules/s3) | Raw, curated, and scripts buckets — versioning, AES-256 server-side encryption, public-access block, and per-zone lifecycle rules (raw ages to Standard-IA at 90 days, curated at 180, noncurrent versions expire) |
| `iam` | [`modules/iam`](modules/iam) | Two least-privilege roles: a Glue execution role (read raw + scripts, write curated, write Glue logs — nothing else) and a Redshift role (read curated only) |
| `glue` | [`modules/glue`](modules/glue) | Uploads the PySpark script to S3 (`aws_s3_object` with `etag = filemd5(...)` so script edits re-upload), the Glue job (Glue 4.0, G.1X × 2, max 1 concurrent run), a CloudWatch log group, and an optional EventBridge schedule with its own single-job IAM role |
| `redshift` | [`modules/redshift`](modules/redshift) | Redshift Serverless namespace (database, admin user, log exports, default IAM role) and workgroup (8 RPU base capacity, not publicly accessible) |

The root module ([`main.tf`](main.tf)) composes these four, looks up the default VPC subnets for the workgroup, and passes bucket ARNs into IAM so policies are scoped to exactly the buckets this stack creates.

---

## IaC practices demonstrated

- **Modules with a clean interface** — each module takes typed variables, exposes outputs, and hides its resources. The root only wires outputs to inputs (e.g. `module.s3.raw_bucket_arn` → IAM policy scope).
- **Variables + validation** — environment is validated (`dev`/`staging`/`prod`), the Redshift password is a `sensitive` variable supplied via environment variable, and every tunable (worker type, capacity, retention, schedule) is a variable with a cost-conscious default. See [`variables.tf`](variables.tf) and [`terraform.tfvars.example`](terraform.tfvars.example).
- **Provider and version pinning** — `required_version = ">= 1.5.0"`, AWS provider `~> 5.0`, and a committed `.terraform.lock.hcl` so every machine resolves the same provider build.
- **Least-privilege IAM** — policies are built with `aws_iam_policy_document` data sources and scoped to specific bucket ARNs and log-group prefixes. Glue cannot read curated data it did not write beyond its own zone, Redshift cannot write anywhere, and the scheduler role can start exactly one job. No `*` resources, no managed full-access policies.
- **Tagging strategy** — a single `common_tags` local (Project, Environment, Owner, ManagedBy) applied through the provider's `default_tags` plus per-resource merges, so cost allocation and ownership are consistent.
- **Remote state, ready but not required** — local state by default so the project validates anywhere; the S3 + DynamoDB backend block is in [`versions.tf`](versions.tf), commented, with migration steps in the runbook.
- **`for_each` over copy-paste** — the three buckets and their versioning/encryption/public-access settings are one resource block each, keyed by zone.
- **Change detection for code artifacts** — the Glue script upload uses `filemd5` as its etag, so editing the script is itself a plan-visible change.

---

## How to run

Full step-by-step instructions, including AWS account setup and cost guardrails, are in [`RUNBOOK.md`](RUNBOOK.md). The short version:

```bash
# 1. Configure variables (never commit terraform.tfvars)
cp terraform.tfvars.example terraform.tfvars
export TF_VAR_redshift_admin_password="..."   # Redshift password rules apply

# 2. Initialize, format-check, and validate (no AWS account needed for validate)
terraform init -backend=false
terraform fmt -check -recursive
terraform validate

# 3. Preview and apply (AWS credentials required)
terraform plan -out=tfplan
terraform apply tfplan

# 4. Run the pipeline
aws s3 cp sample-data/events.json "s3://$(terraform output -raw raw_bucket_name)/events/events.json"
aws glue start-job-run --job-name "$(terraform output -raw glue_job_name)"

# 5. Tear everything down when done (stops all cost)
terraform destroy
```

---

## Verified run (Dec 12, 2026 — local moto emulation, NOT AWS production)

This stack was executed end to end on **Dec 12, 2026** against **moto 5.2.7**
(a local AWS API emulator running on `127.0.0.1:5000`) — **not** against a
real AWS account. No AWS credentials, account, or spend were involved, and
nothing here is a production deployment claim. Toolchain: **Terraform
v1.17.3** (official HashiCorp release, checksum-verified), AWS provider
**v5.100.0** (resolved from the `~> 5.0` constraint, recorded in
`.terraform.lock.hcl`), Python 3.12, boto3 1.44.23 for verification.

The provider was pointed at moto through a local override file
(`moto_local_override.tf`, git-ignored via `*_override.tf`) with dummy
`test` credentials and per-service `endpoints`. A clearly labeled copy is
committed as [`local-moto-override.tf.example`](local-moto-override.tf.example)
— local-test example only, never production configuration. A dummy
Redshift password was supplied via `TF_VAR_redshift_admin_password` for the
local run only.

```text
$ terraform fmt -check -recursive
(no output — all files formatted; exit code 0)

$ terraform init -backend=false
- Installing hashicorp/aws v5.100.0...
- Installed hashicorp/aws v5.100.0 (signed by HashiCorp)
Terraform has been successfully initialized!

$ terraform validate
Success! The configuration is valid.

$ terraform plan                      # defaults, schedule off
Plan: 26 to add, 0 to change, 0 to destroy.

$ terraform plan -var enable_schedule=true
Plan: 31 to add, 0 to change, 0 to destroy.
```

### What actually applied vs. plan-only

moto 5.2.7 does not implement Redshift Serverless (its API returns HTTP 500),
so the namespace/workgroup are **plan-only** evidence. Everything else was
really applied to the emulator with the EventBridge schedule enabled:

```text
$ terraform apply -var enable_schedule=true \
    -target=module.s3 -target=module.iam -target=module.glue
Apply complete! Resources: 29 added, 0 changed, 0 destroyed.

$ terraform plan -var enable_schedule=true   # immediately after apply
  # module.redshift.aws_redshiftserverless_namespace.this will be created
  # module.redshift.aws_redshiftserverless_workgroup.this will be created
Plan: 2 to add, 2 to change, 0 to destroy.
```

(The 2 in-place changes are moto fidelity quirks — a Glue job ARN without an
account ID and `tags_all` drift — not configuration changes. The `-target`
flags exist solely to exclude the two Redshift Serverless resources moto
cannot create; a real AWS run would apply the full 31 with no targets.)

Applied and verified via boto3 against moto:

- **S3 (15 resources):** `aws-data-pipeline-dev-{raw,curated,scripts}` —
  versioning `Enabled`, SSE `AES256`, all four public-access-block flags on,
  lifecycle rules `raw-aging` / `curated-aging` / `scripts-cleanup` present.
- **IAM (6 resources):** Glue + Redshift roles, their scoped policies, and
  both attachments.
- **Glue (3 resources):** script object `glue/transform_events.py` in the
  scripts bucket, job `aws-data-pipeline-dev-transform-events`
  (Glue 4.0, G.1X × 2), CloudWatch log group
  `/aws-glue/jobs/aws-data-pipeline-dev-transform-events`.
- **EventBridge schedule (5 resources, `enable_schedule=true`):** scheduler
  role/policy/attachment, rule `aws-data-pipeline-dev-glue-schedule`
  (`rate(1 day)`), and its Glue target.
- **Plan-only (2 resources):** Redshift Serverless namespace + workgroup —
  present in every plan above, never applied, because moto returns HTTP 500
  for that API. They remain untested against real AWS.

Teardown was verified the same way:

```text
$ terraform destroy -var enable_schedule=true
Destroy complete! Resources: 29 destroyed.
```

After destroy, boto3 confirmed zero buckets, zero IAM roles/policies, no
Glue job (`EntityNotFoundException`), no log groups, and no EventBridge
rules, and `terraform state list` was empty. Applying this stack to a real
AWS account is documented in [`RUNBOOK.md`](RUNBOOK.md) and has **not** been
done yet.

---

## Repository layout

```text
.
├── main.tf                    # provider, tagging locals, module composition
├── variables.tf               # typed inputs with validation + sensitive password
├── outputs.tf                 # bucket names, job name, Redshift endpoint, role ARNs
├── versions.tf                # version pins + commented S3 remote-state backend
├── terraform.tfvars.example   # copy to terraform.tfvars (git-ignored)
├── local-moto-override.tf.example  # local moto emulation override (example only)
├── glue-script/
│   └── transform_events.py    # PySpark: raw JSON -> quality gates -> Parquet
├── sample-data/
│   └── events.json            # sample events (includes a duplicate + bad row)
├── modules/
│   ├── s3/                    # raw / curated / scripts buckets + lifecycle
│   ├── iam/                   # Glue + Redshift least-privilege roles
│   ├── glue/                  # script upload, job, log group, EventBridge
│   └── redshift/              # Serverless namespace + workgroup
├── RUNBOOK.md                 # account setup, apply/destroy, troubleshooting
├── INTERVIEW-PREP.md          # Terraform/IaC questions answered from this project
└── RESUME-EVIDENCE.md         # honest, project-scoped resume wording
```

---

## Design choices worth noting

- **Redshift Serverless over EMR Serverless:** the serving layer is SQL analytics over curated Parquet, so a warehouse fits better than a Spark cluster, and Serverless bills per RPU-hour only while queries run — an 8 RPU base capacity is the cheapest way to keep this stack honest to run.
- **Default VPC subnets:** the root module looks up the account's default VPC so the workgroup runs in a fresh account with zero networking setup. In production this would be private subnets from a VPC module; the runbook calls this out.
- **Schedule off by default:** `enable_schedule = false` keeps a portfolio `apply` from creating a recurring job trigger. Flipping one variable adds the EventBridge rule, target, and its scoped IAM role.
- **Sample data is deliberately dirty:** `sample-data/events.json` contains a duplicate `event_id` and a row with an empty `user_id`, so the quality gates in the transform visibly do something on the first run.

---

## Author

**Pravat Adhikari** — Data Engineer · [github.com/adhocpra](https://github.com/adhocpra)

Production background: AWS data pipelines (S3, Glue, EMR, Redshift) and Databricks/PySpark at Capital One and Kaiser Permanente. This project is my infrastructure-as-code work: the same services, provisioned by me, in Terraform.
