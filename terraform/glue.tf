data "archive_file" "package" {
  type        = "zip"
  source_dir  = "${path.module}/../src"
  output_path = "${path.module}/../dist/parcel_lake.zip"
  excludes    = ["**/__pycache__/**", "*.egg-info/**"]
}

resource "aws_s3_object" "package" {
  bucket      = aws_s3_bucket.lake.id
  key         = "code/parcel_lake-${data.archive_file.package.output_md5}.zip"
  source      = data.archive_file.package.output_path
  source_hash = data.archive_file.package.output_md5
}

resource "aws_s3_object" "script" {
  for_each    = toset(["process", "curate"])
  bucket      = aws_s3_bucket.lake.id
  key         = "code/${each.key}.py"
  source      = "${path.module}/../glue/${each.key}.py"
  source_hash = filemd5("${path.module}/../glue/${each.key}.py")
}

resource "aws_glue_job" "job" {
  for_each          = aws_s3_object.script
  name              = "${var.name}-${each.key}"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "6.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 15 # minutes: limits the cost of a job that hangs
  max_retries       = 0  # Step Functions retries
  command {
    script_location = "s3://${aws_s3_bucket.lake.id}/${each.value.key}"
    python_version  = "3"
  }
  execution_property {
    max_concurrent_runs = 1
  }
  default_arguments = {
    "--bucket"                           = aws_s3_bucket.lake.id
    "--database"                         = aws_glue_catalog_database.lake.name
    "--extra-py-files"                   = "s3://${aws_s3_bucket.lake.id}/${aws_s3_object.package.key}"
    "--enable-continuous-cloudwatch-log" = "true"
    "--TempDir"                          = "s3://${aws_s3_bucket.lake.id}/temp/"
  }
}

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${var.name}-glue"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

locals {
  catalog_arns = [
    "arn:aws:glue:${var.region}:${local.account}:catalog",
    aws_glue_catalog_database.lake.arn,
    "arn:aws:glue:${var.region}:${local.account}:table/${aws_glue_catalog_database.lake.name}/*",
  ]
}

data "aws_iam_policy_document" "glue" {
  statement {
    sid       = "ListLake"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    sid       = "ReadLake"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    sid     = "WriteEverythingExceptRawAndCode"
    actions = ["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = [
      for folder in ["processed", "curated", "quarantine", "manifests", "temp"] :
      "${aws_s3_bucket.lake.arn}/${folder}/*"
    ]
  }
  statement {
    sid = "Catalog"
    actions = [
      "glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable",
      "glue:GetPartition", "glue:GetPartitions", "glue:CreatePartition",
      "glue:UpdatePartition", "glue:DeletePartition", "glue:BatchDeletePartition",
    ]
    resources = local.catalog_arns
  }
  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["arn:aws:logs:${var.region}:${local.account}:log-group:/aws-glue/*"]
  }
}

resource "aws_iam_role_policy" "glue" {
  name   = "lake-access"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue.json
}
