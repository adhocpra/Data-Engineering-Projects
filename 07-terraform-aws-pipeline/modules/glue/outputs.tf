output "job_name" {
  description = "Name of the Glue job."
  value       = aws_glue_job.transform.name
}

output "job_arn" {
  description = "ARN of the Glue job."
  value       = aws_glue_job.transform.arn
}

output "log_group_name" {
  description = "CloudWatch log group for Glue output."
  value       = aws_cloudwatch_log_group.glue.name
}

output "script_s3_uri" {
  description = "S3 URI of the uploaded PySpark script."
  value       = "s3://${var.scripts_bucket_id}/${aws_s3_object.script.key}"
}
