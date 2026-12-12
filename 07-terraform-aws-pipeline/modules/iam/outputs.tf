output "glue_role_arn" {
  description = "ARN of the Glue execution role."
  value       = aws_iam_role.glue.arn
}

output "glue_role_name" {
  description = "Name of the Glue execution role."
  value       = aws_iam_role.glue.name
}

output "redshift_role_arn" {
  description = "ARN of the Redshift S3-read role."
  value       = aws_iam_role.redshift.arn
}
