resource "aws_sns_topic" "alerts" {
  name = "${var.name}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alert_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

locals {
  on_failure = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "NotifyFailure" }]

  glue_states = {
    for name, following in {
      process = "Curate"
      curate  = var.enable_redshift ? "LoadWarehouse" : "Done"
      } : title(name) => {
      Type     = "Task"
      Resource = "arn:aws:states:::glue:startJobRun.sync"
      Parameters = {
        JobName = aws_glue_job.job[name].name
        Arguments = {
          "--ingest_date.$" = "$.ingest_date"
          "--run_id.$"      = "$$.Execution.Name"
        }
      }
      ResultPath = null
      # Repeating a job is safe: it publishes only complete partitions, from a new folder.
      Retry = [{ ErrorEquals = ["States.TaskFailed"], IntervalSeconds = 60, MaxAttempts = 1 }]
      Catch = local.on_failure
      Next  = following
    }
  }

  warehouse_states = {
    for function in aws_lambda_function.load : "LoadWarehouse" => {
      Type     = "Task"
      Resource = "arn:aws:states:::lambda:invoke"
      Parameters = {
        FunctionName = function.arn
        Payload = {
          "ingest_date.$" = "$.ingest_date"
          "run_id.$"      = "$$.Execution.Name"
        }
      }
      ResultPath = null
      Retry      = [{ ErrorEquals = ["States.TaskFailed"], IntervalSeconds = 30, MaxAttempts = 1 }]
      Catch      = local.on_failure
      Next       = "Done"
    }
  }

  other_states = {
    FindDate = {
      Type    = "Choice"
      Choices = [{ Variable = "$.scheduled_time", IsPresent = true, Next = "UseScheduledDate" }]
      Default = "Process"
    }
    UseScheduledDate = {
      Type       = "Pass"
      Parameters = { "ingest_date.$" = "States.ArrayGetItem(States.StringSplit($.scheduled_time, 'T'), 0)" }
      Next       = "Process"
    }
    Done = { Type = "Succeed" }
    NotifyFailure = {
      Type     = "Task"
      Resource = "arn:aws:states:::sns:publish"
      Parameters = {
        TopicArn    = aws_sns_topic.alerts.arn
        Subject     = "${var.name}: a run failed"
        "Message.$" = "States.JsonToString($)"
      }
      ResultPath = null
      Next       = "Failed"
    }
    Failed = { Type = "Fail", Error = "PipelineFailed", Cause = "The alert contains the error." }
  }

  workflow_definition = jsonencode({
    Comment        = "Raw files to curated tables for one arrival date"
    StartAt        = "FindDate"
    TimeoutSeconds = 3600
    States         = merge(local.other_states, local.glue_states, local.warehouse_states)
  })
}

data "aws_iam_policy_document" "workflow_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "workflow" {
  name               = "${var.name}-workflow"
  assume_role_policy = data.aws_iam_policy_document.workflow_assume.json
}

data "aws_iam_policy_document" "workflow" {
  statement {
    actions   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
    resources = [for job in aws_glue_job.job : job.arn]
  }
  statement {
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
  }
  dynamic "statement" {
    for_each = aws_lambda_function.load
    content {
      actions   = ["lambda:InvokeFunction"]
      resources = [statement.value.arn]
    }
  }
}

resource "aws_iam_role_policy" "workflow" {
  name   = "run-pipeline"
  role   = aws_iam_role.workflow.id
  policy = data.aws_iam_policy_document.workflow.json
}

resource "aws_budgets_budget" "monthly" {
  count        = var.alert_email == "" ? 0 : 1
  name         = "${var.name}-monthly"
  budget_type  = "COST"
  limit_amount = var.monthly_budget_usd
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }
}
