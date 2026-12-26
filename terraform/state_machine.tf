# Kept apart from workflow.tf because the simulator cannot create these resources.

resource "aws_sfn_state_machine" "pipeline" {
  name       = var.name
  role_arn   = aws_iam_role.workflow.arn
  definition = local.workflow_definition
}

output "state_machine_arn" {
  value = aws_sfn_state_machine.pipeline.arn
}

# Schedule

data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${var.name}-scheduler"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

resource "aws_iam_role_policy" "scheduler" {
  name = "start-pipeline"
  role = aws_iam_role.scheduler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "states:StartExecution"
      Resource = aws_sfn_state_machine.pipeline.arn
    }]
  })
}

resource "aws_scheduler_schedule" "daily" {
  name                = "${var.name}-daily"
  state               = var.enable_schedule ? "ENABLED" : "DISABLED"
  schedule_expression = "cron(30 23 * * ? *)" # UTC, after the last files of the day
  flexible_time_window {
    mode = "OFF"
  }
  target {
    arn      = aws_sfn_state_machine.pipeline.arn
    role_arn = aws_iam_role.scheduler.arn
    # Not jsonencode, which would escape the angle brackets.
    input = "{\"scheduled_time\": \"<aws.scheduler.scheduled-time>\"}"
  }
}
