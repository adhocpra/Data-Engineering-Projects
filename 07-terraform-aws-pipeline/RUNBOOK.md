# Runbook — Terraform AWS Data Pipeline

Step-by-step for taking this project from a clean machine to a running pipeline, and back to zero cost. Written for a first Terraform + AWS run.

---

## 1. Install Terraform

Download a recent stable 1.x release from <https://releases.hashicorp.com/terraform/> (this project was validated with **Terraform v1.9.8**; anything ≥ 1.5 works).

```bash
# Linux (amd64) example
curl -fsSL -o terraform.zip https://releases.hashicorp.com/terraform/1.9.8/terraform_1.9.8_linux_amd64.zip
unzip terraform.zip
sudo mv terraform /usr/local/bin/
terraform version
```

On macOS: `brew install hashicorp/tap/terraform`. On Windows: download the zip, extract `terraform.exe`, and add its folder to PATH.

Also install the AWS CLI v2: <https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html>

---

## 2. Create an AWS account and a Terraform IAM user

1. Create an AWS account at <https://aws.amazon.com/> (free tier applies; a card is required for verification). Enable MFA on the root user, then stop using root.
2. In IAM, create a user named e.g. `terraform-pipeline` with **programmatic access only** (no console password needed).
3. Attach the policy below. It is scoped to what this stack creates — S3 buckets with the project prefix, Glue, Redshift Serverless, IAM roles/policies with the project prefix, CloudWatch Logs/EventBridge, and read-only VPC lookups. It is deliberately **not** AdministratorAccess.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "S3ProjectBuckets",
      "Effect": "Allow",
      "Action": ["s3:*"],
      "Resource": [
        "arn:aws:s3:::aws-data-pipeline-*",
        "arn:aws:s3:::aws-data-pipeline-*/*"
      ]
    },
    {
      "Sid": "GlueAndLogs",
      "Effect": "Allow",
      "Action": [
        "glue:*",
        "logs:CreateLogGroup",
        "logs:DeleteLogGroup",
        "logs:PutRetentionPolicy",
        "logs:DescribeLogGroups",
        "logs:TagResource",
        "logs:UntagResource",
        "logs:ListTagsForResource"
      ],
      "Resource": "*"
    },
    {
      "Sid": "RedshiftServerless",
      "Effect": "Allow",
      "Action": ["redshift-serverless:*", "redshift:DescribeClusters"],
      "Resource": "*"
    },
    {
      "Sid": "IamProjectRolesOnly",
      "Effect": "Allow",
      "Action": [
        "iam:CreateRole",
        "iam:DeleteRole",
        "iam:GetRole",
        "iam:TagRole",
        "iam:CreatePolicy",
        "iam:DeletePolicy",
        "iam:GetPolicy",
        "iam:CreatePolicyVersion",
        "iam:DeletePolicyVersion",
        "iam:ListPolicyVersions",
        "iam:AttachRolePolicy",
        "iam:DetachRolePolicy",
        "iam:PassRole",
        "iam:ListRolePolicies",
        "iam:ListAttachedRolePolicies"
      ],
      "Resource": [
        "arn:aws:iam::*:role/aws-data-pipeline-*",
        "arn:aws:iam::*:policy/aws-data-pipeline-*"
      ]
    },
    {
      "Sid": "EventBridgeSchedule",
      "Effect": "Allow",
      "Action": [
        "events:PutRule",
        "events:DeleteRule",
        "events:DescribeRule",
        "events:PutTargets",
        "events:RemoveTargets",
        "events:TagResource",
        "events:UntagResource",
        "events:ListTagsForResource"
      ],
      "Resource": "*"
    },
    {
      "Sid": "VpcLookups",
      "Effect": "Allow",
      "Action": [
        "ec2:DescribeVpcs",
        "ec2:DescribeSubnets",
        "ec2:DescribeSecurityGroups"
      ],
      "Resource": "*"
    }
  ]
}
```

> If you change `project_name` in `terraform.tfvars`, update the `aws-data-pipeline-*` prefixes in this policy to match, or IAM/S3 calls will be denied.

4. Configure credentials locally (the access key is shown once — store it in a password manager):

```bash
aws configure
# AWS Access Key ID / Secret Access Key: from the IAM user above
# Default region: us-east-1
# Default output format: json

aws sts get-caller-identity   # confirms which account/user you are
```

Never commit access keys, and never put them in `terraform.tfvars` — the AWS provider reads them from the environment/CLI config.

---

## 3. Configure variables

```bash
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars` if you want a different region or project name. For the Redshift admin password, prefer the environment variable so it never sits in a file:

```bash
export TF_VAR_redshift_admin_password="Your-Strong-Password-123"
```

Redshift password rules: 8–64 characters, must contain an uppercase letter, a lowercase letter, and a number; cannot contain `/`, `"`, `@`, or spaces.

---

## 4. Init, format, validate (no cost, no account changes)

```bash
terraform init -backend=false
terraform fmt -check -recursive
terraform validate
```

Expected: `Terraform has been successfully initialized!` and `Success! The configuration is valid.` These exact outputs are recorded in the README's Validation evidence section.

---

## 5. Plan — capture and read it before applying

```bash
terraform plan -out=tfplan
```

**What the plan should show** (default variables, schedule disabled): **26 resources to add, 0 to change, 0 to destroy** —

| Module | Resources |
|---|---|
| `s3` | 3 buckets + 3 versioning + 3 encryption + 3 public-access-block + 3 lifecycle = 15 |
| `iam` | 2 roles + 2 policies + 2 attachments = 6 |
| `glue` | 1 script object + 1 log group + 1 Glue job = 3 |
| `redshift` | 1 namespace + 1 workgroup = 2 |

With `enable_schedule = true`, add 5 more (scheduler role, policy, attachment, EventBridge rule, target) for **31 to add**.

Read the plan before applying: check bucket names, the Glue job name, the 8 RPU base capacity, and that every IAM policy resource is a project-scoped ARN. Save the plan summary line (`Plan: 26 to add...`) — it is good portfolio evidence alongside `terraform output` after apply. The three `data` lookups (default VPC, subnets, security group) are reads, not creates, and do not count toward the 26.

---

## 6. Apply

```bash
terraform apply tfplan
```

Redshift Serverless namespace/workgroup creation takes several minutes; S3 and IAM are fast. When it finishes, capture the outputs:

```bash
terraform output
```

You should see the three bucket names, the Glue job name, the log group, the Redshift namespace/workgroup names and endpoint, and both role ARNs.

---

## 7. Run the pipeline end to end

```bash
# Land the sample events in the raw zone
aws s3 cp sample-data/events.json "s3://$(terraform output -raw raw_bucket_name)/events/events.json"

# Start the Glue job and watch it
aws glue start-job-run --job-name "$(terraform output -raw glue_job_name)"
aws glue get-job-runs --job-name "$(terraform output -raw glue_job_name)" --max-items 1

# Confirm curated Parquet landed, partitioned by event_date
aws s3 ls "s3://$(terraform output -raw curated_bucket_name)/events/" --recursive
```

Expected: 4 curated records survive the quality gates (6 sample rows − 1 duplicate `evt-001` − 1 row with an empty `user_id`), under `event_date=2026-12-01/` and `event_date=2026-12-02/` partitions. Job logs are in the CloudWatch log group from `terraform output glue_log_group_name`.

Query from Redshift (console Query Editor v2, or any SQL client against the workgroup endpoint):

```sql
CREATE EXTERNAL SCHEMA IF NOT EXISTS curated_ext
FROM DATA CATALOG DATABASE 'analytics' IAM_ROLE '<redshift_role_arn output>';
-- or COPY into a table from the curated prefix:
-- COPY events FROM 's3://<curated-bucket>/events/' IAM_ROLE '<arn>' FORMAT PARQUET;
```

---

## 8. Cost guardrails

- **Redshift Serverless** is the only always-on cost: it bills per RPU-hour while the workgroup is active. 8 RPUs (the minimum, and this project's default) is roughly $0.36/hour while running queries; idle workgroups pause compute but storage still bills. Do the demo, then destroy.
- **Glue** bills per DPU-hour only while a job runs (2 × G.1X ≈ a few cents for the sample run).
- **S3 + CloudWatch** at this scale are effectively free-tier noise.
- Set an **AWS Budgets alert** (e.g. $5/month) on the account before the first apply — five minutes of setup that removes all cost anxiety.
- Golden rule for portfolio work: `terraform destroy` the same day you `apply`.

---

## 9. Destroy

```bash
terraform destroy
```

Type `yes` when prompted. Expect `Destroy complete! Resources: 26 destroyed.` (31 with the schedule enabled). Versioned S3 buckets must be empty before deletion — if destroy stalls on a bucket, empty it including versions:

```bash
aws s3api delete-objects --bucket <bucket> \
  --delete "$(aws s3api list-object-versions --bucket <bucket> \
    --query '{Objects: Versions[].{Key:Key,VersionId:VersionId}}' --output json)"
```

Then re-run `terraform destroy`. Afterwards, verify in the console (S3, Glue, Redshift Serverless, IAM) that nothing with the project prefix remains, and check the billing dashboard the next day.

---

## 10. Remote state (when you want team-grade state)

Local state (`terraform.tfstate`, git-ignored) is fine for a solo portfolio run. To move to the S3 backend sketched in `versions.tf`:

1. Create a state bucket (versioning + SSE on) and a DynamoDB table `terraform-state-lock` with partition key `LockID` (String).
2. Uncomment the `backend "s3"` block in `versions.tf` and fill in your bucket name.
3. Run `terraform init -migrate-state` and confirm the migration.
4. From then on, state is versioned in S3 and locked via DynamoDB, so two people (or CI) cannot apply over each other.

---

## 11. Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `Error: No valid credential sources found` | AWS CLI not configured in this shell | Run `aws configure` / check `aws sts get-caller-identity` |
| `BucketAlreadyExists` / `BucketAlreadyOwnedByYou` | S3 names are globally unique; someone (or a past run) has the name | Change `project_name` in `terraform.tfvars` (and the IAM policy prefixes), re-plan |
| IAM `AccessDenied` on create role/policy | Policy prefix does not match `project_name` | Align the `aws-data-pipeline-*` prefixes in the Terraform-user policy |
| Redshift password rejected | Password rules not met | 8–64 chars, upper + lower + number, no `/ " @` or spaces |
| `data.aws_vpc.default` not found | The account/region has no default VPC (deleted) | Recreate a default VPC (VPC console → Actions → Create default VPC) or pass real subnet IDs into the redshift module |
| Glue job fails: `NoSuchKey` / empty input | Sample data not uploaded, or wrong prefix | Upload to `events/events.json` under the raw bucket (step 7) |
| Glue job fails: access denied on S3 | Job role policy vs. bucket ARN mismatch | Re-run `terraform plan` — the IAM module scopes to module outputs; a stale apply after renaming buckets needs a fresh apply |
| Destroy hangs on S3 bucket | Versioned objects remain | Empty versions (step 9), then destroy again |
| Plan wants to replace the Glue script object | You edited `transform_events.py` — that is the `filemd5` etag working | Apply; the new script uploads and the next job run uses it |

---

## 12. What to capture for your portfolio

After your first successful run, save these (they turn "I wrote Terraform" into evidence):

1. The `terraform plan` summary line and the full plan text.
2. `terraform output` after apply.
3. The Glue job run screenshot/console output and the curated S3 listing showing `event_date=` partitions.
4. One Redshift query result over the curated data.
5. The `terraform destroy` completion line.

Add them to the README's Validation evidence section or a `docs/` folder in the repo.
