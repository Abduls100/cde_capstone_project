# IAM for Airflow (Docker on a laptop) to write into the existing data lake

resource "aws_iam_user" "pipeline_caller" {
  name = "cde-pipeline-caller"
}

data "aws_iam_policy_document" "pipeline_trust" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = [aws_iam_user.pipeline_caller.arn]
    }
  }
}

resource "aws_iam_role" "pipeline" {
  name               = "cde-pipeline"
  assume_role_policy = data.aws_iam_policy_document.pipeline_trust.json
}

data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "WriteRawData"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.cdebite-data-lake.arn}/raw/supabase/*"]
  }

  statement {
    sid       = "AirflowTaskLogs"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["${aws_s3_bucket.cdebite-data-lake.arn}/airflow/logs/*"]
  }

  statement {
    sid       = "ListAirflowLogs"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.cdebite-data-lake.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["airflow/logs/*"]
    }
  }
}

resource "aws_iam_role_policy" "pipeline" {
  name   = "cde-pipeline-s3"
  role   = aws_iam_role.pipeline.id
  policy = data.aws_iam_policy_document.pipeline.json
}

resource "aws_iam_user_policy" "pipeline_assume" {
  name = "assume-cde-pipeline"
  user = aws_iam_user.pipeline_caller.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "sts:AssumeRole"
      Resource = aws_iam_role.pipeline.arn
    }]
  })
}

output "pipeline_role_arn" {
  value = aws_iam_role.pipeline.arn
}