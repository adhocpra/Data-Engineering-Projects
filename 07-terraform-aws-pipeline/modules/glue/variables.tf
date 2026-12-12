variable "name_prefix" {
  description = "Prefix for the Glue job and related resources."
  type        = string
}

variable "scripts_bucket_id" {
  description = "Bucket the PySpark script is uploaded to."
  type        = string
}

variable "raw_bucket_id" {
  description = "Raw-zone bucket the job reads from."
  type        = string
}

variable "curated_bucket_id" {
  description = "Curated-zone bucket the job writes Parquet to."
  type        = string
}

variable "glue_role_arn" {
  description = "IAM role ARN the Glue job runs as."
  type        = string
}

variable "script_local_path" {
  description = "Local path to the PySpark script uploaded to S3."
  type        = string
}

variable "worker_type" {
  description = "Glue worker type."
  type        = string
  default     = "G.1X"
}

variable "number_of_workers" {
  description = "Number of Glue workers."
  type        = number
  default     = 2
}

variable "log_retention_days" {
  description = "CloudWatch Logs retention in days."
  type        = number
  default     = 14
}

variable "enable_schedule" {
  description = "Create the EventBridge schedule for the job."
  type        = bool
  default     = false
}

variable "schedule_expression" {
  description = "EventBridge schedule expression."
  type        = string
  default     = "rate(1 day)"
}

variable "tags" {
  description = "Tags applied to Glue resources."
  type        = map(string)
  default     = {}
}
