terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # ---------------------------------------------------------------------------
  # Remote state (recommended for team use) — disabled by default.
  #
  # Local state is used out of the box so `terraform init -backend=false`,
  # `terraform validate`, and a first `terraform plan` work without any
  # pre-created backend bucket. For shared / team use, create an S3 bucket
  # (versioning + SSE enabled) and a DynamoDB table for locking, then
  # uncomment the block below and run `terraform init -migrate-state`.
  # See RUNBOOK.md, "Remote state" section.
  # ---------------------------------------------------------------------------
  # backend "s3" {
  #   bucket         = "pravat-terraform-state-<your-account-id>"
  #   key            = "terraform-aws-pipeline/terraform.tfstate"
  #   region         = "us-east-1"
  #   dynamodb_table = "terraform-state-lock"
  #   encrypt        = true
  # }
}
