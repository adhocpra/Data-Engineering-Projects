variable "name_prefix" {
  description = "Prefix for bucket names (project-environment)."
  type        = string
}

variable "tags" {
  description = "Tags applied to every bucket."
  type        = map(string)
  default     = {}
}
