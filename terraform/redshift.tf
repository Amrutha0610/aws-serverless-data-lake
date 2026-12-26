# Everything here is created only with enable_redshift = true.

locals {
  redshift = var.enable_redshift ? 1 : 0
}

resource "aws_redshiftserverless_namespace" "lake" {
  count                 = local.redshift
  namespace_name        = var.name
  db_name               = "warehouse"
  manage_admin_password = true # AWS creates it and keeps it in Secrets Manager
  iam_roles             = [aws_iam_role.copy[0].arn]
}

resource "aws_redshiftserverless_workgroup" "lake" {
  count               = local.redshift
  namespace_name      = aws_redshiftserverless_namespace.lake[0].namespace_name
  workgroup_name      = var.name
  base_capacity       = 4 # the smallest size; not available in every region
  max_capacity        = 4
  publicly_accessible = false
}

resource "aws_redshiftserverless_usage_limit" "daily" {
  count         = local.redshift
  resource_arn  = aws_redshiftserverless_workgroup.lake[0].arn
  usage_type    = "serverless-compute"
  period        = "daily"
  amount        = var.redshift_daily_rpu_hours
  breach_action = "deactivate"
}

# Role that Redshift uses to read files

resource "aws_iam_role" "copy" {
  count = local.redshift
  name  = "${var.name}-redshift-copy"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = ["redshift.amazonaws.com", "redshift-serverless.amazonaws.com"] }
    }]
  })
}

data "aws_iam_policy_document" "read_curated" {
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.lake.arn}/curated/*", "${aws_s3_bucket.lake.arn}/manifests/*"]
  }
}

resource "aws_iam_role_policy" "copy" {
  count  = local.redshift
  name   = "read-curated"
  role   = aws_iam_role.copy[0].id
  policy = data.aws_iam_policy_document.read_curated.json
}

# Lambda function that runs the load

resource "aws_cloudwatch_log_group" "load" {
  count             = local.redshift
  name              = "/aws/lambda/${var.name}-load"
  retention_in_days = 14
}

resource "aws_lambda_function" "load" {
  count            = local.redshift
  function_name    = "${var.name}-load"
  role             = aws_iam_role.load[0].arn
  runtime          = "python3.13"
  handler          = "parcel_lake.warehouse.handler"
  filename         = data.archive_file.package.output_path
  source_code_hash = data.archive_file.package.output_base64sha256
  memory_size      = 256
  timeout          = 900
  environment {
    variables = {
      LAKE_BUCKET            = aws_s3_bucket.lake.id
      GLUE_DATABASE          = aws_glue_catalog_database.lake.name
      REDSHIFT_WORKGROUP     = aws_redshiftserverless_workgroup.lake[0].workgroup_name
      REDSHIFT_DATABASE      = aws_redshiftserverless_namespace.lake[0].db_name
      REDSHIFT_SECRET_ARN    = aws_redshiftserverless_namespace.lake[0].admin_password_secret_arn
      REDSHIFT_COPY_ROLE_ARN = aws_iam_role.copy[0].arn
    }
  }
  depends_on = [aws_cloudwatch_log_group.load]
}

resource "aws_iam_role" "load" {
  count = local.redshift
  name  = "${var.name}-load"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

data "aws_iam_policy_document" "load" {
  count                   = local.redshift
  source_policy_documents = [data.aws_iam_policy_document.read_curated.json]
  statement {
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.lake.arn}/manifests/redshift/*"]
  }
  statement {
    actions   = ["glue:GetTable", "glue:GetPartitions"]
    resources = local.catalog_arns
  }
  statement {
    actions   = ["redshift-data:BatchExecuteStatement"]
    resources = [aws_redshiftserverless_workgroup.lake[0].arn]
  }
  statement {
    # Statement IDs are not known in advance, so these cannot name a resource.
    actions   = ["redshift-data:DescribeStatement", "redshift-data:CancelStatement"]
    resources = ["*"]
  }
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_redshiftserverless_namespace.lake[0].admin_password_secret_arn]
  }
  statement {
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.load[0].arn}:*"]
  }
}

resource "aws_iam_role_policy" "load" {
  count  = local.redshift
  name   = "load-warehouse"
  role   = aws_iam_role.load[0].id
  policy = data.aws_iam_policy_document.load[0].json
}
