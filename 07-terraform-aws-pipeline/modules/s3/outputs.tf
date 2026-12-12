output "raw_bucket_id" {
  description = "Name of the raw-zone bucket."
  value       = aws_s3_bucket.this["raw"].id
}

output "raw_bucket_arn" {
  description = "ARN of the raw-zone bucket."
  value       = aws_s3_bucket.this["raw"].arn
}

output "curated_bucket_id" {
  description = "Name of the curated-zone bucket."
  value       = aws_s3_bucket.this["curated"].id
}

output "curated_bucket_arn" {
  description = "ARN of the curated-zone bucket."
  value       = aws_s3_bucket.this["curated"].arn
}

output "scripts_bucket_id" {
  description = "Name of the scripts bucket."
  value       = aws_s3_bucket.this["scripts"].id
}

output "scripts_bucket_arn" {
  description = "ARN of the scripts bucket."
  value       = aws_s3_bucket.this["scripts"].arn
}
