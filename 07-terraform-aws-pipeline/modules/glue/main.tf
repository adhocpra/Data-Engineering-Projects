resource "aws_s3_object" "script" {
  bucket = var.scripts_bucket_id
  key    = "glue/transform_events.py"
  source = var.script_local_path
  etag   = filemd5(var.script_local_path)
  tags   = var.tags
}

resource "aws_cloudwatch_log_group" "glue" {
  name              = "/aws-glue/jobs/${var.name_prefix}-transform-events"
  retention_in_days = var.log_retention_days
  tags              = var.tags
}

resource "aws_glue_job" "transform" {
  name              = "${var.name_prefix}-transform-events"
  role_arn          = var.glue_role_arn
  glue_version      = "4.0"
  worker_type       = var.worker_type
  number_of_workers = var.number_of_workers
  max_retries       = 1
  timeout           = 60

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${var.scripts_bucket_id}/${aws_s3_object.script.key}"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--RAW_BUCKET"                       = var.raw_bucket_id
    "--CURATED_BUCKET"                   = var.curated_bucket_id
    "--RAW_PREFIX"                       = "events/"
    "--CURATED_PREFIX"                   = "events/"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  tags = var.tags
}

# ---------------------------------------------------------------------------
# Optional schedule: EventBridge starts the Glue job on a timer.
# EventBridge needs its own role with glue:StartJobRun on this job only.
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "scheduler_assume" {
  count = var.enable_schedule ? 1 : 0

  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  count = var.enable_schedule ? 1 : 0

  name               = "${var.name_prefix}-scheduler-role"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume[0].json
  tags               = var.tags
}

data "aws_iam_policy_document" "scheduler" {
  count = var.enable_schedule ? 1 : 0

  statement {
    sid       = "StartThisGlueJobOnly"
    effect    = "Allow"
    actions   = ["glue:StartJobRun"]
    resources = [aws_glue_job.transform.arn]
  }
}

resource "aws_iam_policy" "scheduler" {
  count = var.enable_schedule ? 1 : 0

  name   = "${var.name_prefix}-scheduler-policy"
  policy = data.aws_iam_policy_document.scheduler[0].json
  tags   = var.tags
}

resource "aws_iam_role_policy_attachment" "scheduler" {
  count = var.enable_schedule ? 1 : 0

  role       = aws_iam_role.scheduler[0].name
  policy_arn = aws_iam_policy.scheduler[0].arn
}

resource "aws_cloudwatch_event_rule" "schedule" {
  count = var.enable_schedule ? 1 : 0

  name                = "${var.name_prefix}-glue-schedule"
  description         = "Starts the ${aws_glue_job.transform.name} Glue job on a schedule."
  schedule_expression = var.schedule_expression
  tags                = var.tags
}

resource "aws_cloudwatch_event_target" "glue" {
  count = var.enable_schedule ? 1 : 0

  rule     = aws_cloudwatch_event_rule.schedule[0].name
  arn      = aws_glue_job.transform.arn
  role_arn = aws_iam_role.scheduler[0].arn
}
