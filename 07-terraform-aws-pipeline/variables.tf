variable "project_name" {
  description = "Short project name used as a prefix for resource names."
  type        = string
  default     = "aws-data-pipeline"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod). Used in names and tags."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

variable "aws_region" {
  description = "AWS region for all resources."
  type        = string
  default     = "us-east-1"
}

variable "owner" {
  description = "Owner tag applied to every resource."
  type        = string
  default     = "Pravat Adhikari"
}

variable "redshift_db_name" {
  description = "Name of the Redshift Serverless database created in the namespace."
  type        = string
  default     = "analytics"
}

variable "redshift_admin_username" {
  description = "Admin username for the Redshift Serverless namespace."
  type        = string
  default     = "admin"
}

variable "redshift_admin_password" {
  description = "Admin password for Redshift Serverless. Supply via TF_VAR_redshift_admin_password or a local terraform.tfvars (never commit it). Must meet Redshift password rules."
  type        = string
  sensitive   = true
}

variable "redshift_base_capacity" {
  description = "Redshift Serverless base capacity in RPUs. 8 is the minimum and the cheapest setting for a portfolio run."
  type        = number
  default     = 8
}

variable "enable_schedule" {
  description = "Whether to create the EventBridge schedule that triggers the Glue job."
  type        = bool
  default     = false
}

variable "schedule_expression" {
  description = "EventBridge schedule expression for the Glue job (used only when enable_schedule is true)."
  type        = string
  default     = "rate(1 day)"
}

variable "glue_worker_type" {
  description = "Glue worker type for the ETL job."
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Number of Glue workers. 2 is the minimum for G.1X and keeps a portfolio run cheap."
  type        = number
  default     = 2
}

variable "log_retention_days" {
  description = "CloudWatch Logs retention in days for Glue logs."
  type        = number
  default     = 14
}

variable "additional_tags" {
  description = "Extra tags merged onto every resource."
  type        = map(string)
  default     = {}
}
