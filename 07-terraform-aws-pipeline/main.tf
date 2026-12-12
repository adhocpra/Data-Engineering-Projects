provider "aws" {
  region = var.aws_region

  default_tags {
    tags = local.common_tags
  }
}

locals {
  name_prefix = "${var.project_name}-${var.environment}"

  common_tags = merge(
    {
      Project     = var.project_name
      Environment = var.environment
      Owner       = var.owner
      ManagedBy   = "Terraform"
    },
    var.additional_tags,
  )
}

# Default VPC subnets for the Redshift Serverless workgroup.
# In a production account you would pass private subnets from a VPC module
# instead; the default VPC keeps this portfolio stack runnable in a fresh
# account with no extra networking setup.
data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

data "aws_security_group" "default" {
  vpc_id = data.aws_vpc.default.id

  filter {
    name   = "group-name"
    values = ["default"]
  }
}

module "s3" {
  source = "./modules/s3"

  name_prefix = local.name_prefix
  tags        = local.common_tags
}

module "iam" {
  source = "./modules/iam"

  name_prefix        = local.name_prefix
  raw_bucket_arn     = module.s3.raw_bucket_arn
  curated_bucket_arn = module.s3.curated_bucket_arn
  scripts_bucket_arn = module.s3.scripts_bucket_arn
  tags               = local.common_tags
}

module "glue" {
  source = "./modules/glue"

  name_prefix         = local.name_prefix
  scripts_bucket_id   = module.s3.scripts_bucket_id
  raw_bucket_id       = module.s3.raw_bucket_id
  curated_bucket_id   = module.s3.curated_bucket_id
  glue_role_arn       = module.iam.glue_role_arn
  script_local_path   = "${path.module}/glue-script/transform_events.py"
  worker_type         = var.glue_worker_type
  number_of_workers   = var.glue_number_of_workers
  log_retention_days  = var.log_retention_days
  enable_schedule     = var.enable_schedule
  schedule_expression = var.schedule_expression
  tags                = local.common_tags
}

module "redshift" {
  source = "./modules/redshift"

  name_prefix        = local.name_prefix
  db_name            = var.redshift_db_name
  admin_username     = var.redshift_admin_username
  admin_password     = var.redshift_admin_password
  base_capacity      = var.redshift_base_capacity
  redshift_role_arn  = module.iam.redshift_role_arn
  subnet_ids         = data.aws_subnets.default.ids
  security_group_ids = [data.aws_security_group.default.id]
  tags               = local.common_tags
}
