resource "aws_redshiftserverless_namespace" "this" {
  namespace_name      = "${var.name_prefix}-ns"
  db_name             = var.db_name
  admin_username      = var.admin_username
  admin_user_password = var.admin_password

  iam_roles            = [var.redshift_role_arn]
  default_iam_role_arn = var.redshift_role_arn

  log_exports = ["userlog", "connectionlog", "useractivitylog"]

  tags = var.tags
}

resource "aws_redshiftserverless_workgroup" "this" {
  workgroup_name = "${var.name_prefix}-wg"
  namespace_name = aws_redshiftserverless_namespace.this.namespace_name

  base_capacity       = var.base_capacity
  publicly_accessible = false

  subnet_ids         = var.subnet_ids
  security_group_ids = var.security_group_ids

  tags = var.tags
}
