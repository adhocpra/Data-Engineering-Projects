output "raw_bucket_name" {
  description = "S3 bucket for raw ingested files (CSV/JSON)."
  value       = module.s3.raw_bucket_id
}

output "curated_bucket_name" {
  description = "S3 bucket for curated Parquet output written by the Glue job."
  value       = module.s3.curated_bucket_id
}

output "scripts_bucket_name" {
  description = "S3 bucket holding the Glue PySpark script."
  value       = module.s3.scripts_bucket_id
}

output "glue_job_name" {
  description = "Name of the Glue ETL job."
  value       = module.glue.job_name
}

output "glue_log_group_name" {
  description = "CloudWatch log group for Glue job output."
  value       = module.glue.log_group_name
}

output "redshift_namespace_name" {
  description = "Redshift Serverless namespace name."
  value       = module.redshift.namespace_name
}

output "redshift_workgroup_name" {
  description = "Redshift Serverless workgroup name."
  value       = module.redshift.workgroup_name
}

output "redshift_endpoint" {
  description = "Redshift Serverless workgroup endpoint (host:port) for SQL clients."
  value       = module.redshift.endpoint
}

output "glue_role_arn" {
  description = "ARN of the least-privilege IAM role assumed by Glue."
  value       = module.iam.glue_role_arn
}

output "redshift_role_arn" {
  description = "ARN of the IAM role Redshift uses to read curated data from S3."
  value       = module.iam.redshift_role_arn
}
