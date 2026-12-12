variable "name_prefix" {
  description = "Prefix for IAM role and policy names."
  type        = string
}

variable "raw_bucket_arn" {
  description = "ARN of the raw-zone bucket."
  type        = string
}

variable "curated_bucket_arn" {
  description = "ARN of the curated-zone bucket."
  type        = string
}

variable "scripts_bucket_arn" {
  description = "ARN of the scripts bucket."
  type        = string
}

variable "tags" {
  description = "Tags applied to IAM resources."
  type        = map(string)
  default     = {}
}
