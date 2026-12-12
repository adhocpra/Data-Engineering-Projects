variable "name_prefix" {
  description = "Prefix for the namespace and workgroup names."
  type        = string
}

variable "db_name" {
  description = "Database name created in the namespace."
  type        = string
  default     = "analytics"
}

variable "admin_username" {
  description = "Admin username for the namespace."
  type        = string
}

variable "admin_password" {
  description = "Admin password for the namespace."
  type        = string
  sensitive   = true
}

variable "base_capacity" {
  description = "Base capacity in RPUs (minimum 8)."
  type        = number
  default     = 8
}

variable "redshift_role_arn" {
  description = "IAM role Redshift uses to read curated S3 data."
  type        = string
}

variable "subnet_ids" {
  description = "Subnet IDs for the workgroup."
  type        = list(string)
}

variable "security_group_ids" {
  description = "Security group IDs for the workgroup."
  type        = list(string)
}

variable "tags" {
  description = "Tags applied to Redshift resources."
  type        = map(string)
  default     = {}
}
