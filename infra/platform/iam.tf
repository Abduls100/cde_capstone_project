# IAM for Airflow (Docker on a laptop) to write into the existing data lake

resource "aws_iam_user" "pipeline_caller" {
  name = "cde-pipeline-caller"

  # The console stores access key descriptions as user tags; leave them alone
  lifecycle {
    ignore_changes = [tags, tags_all]
  }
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

data "aws_caller_identity" "current" {}

data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "WriteRawData"
    actions   = ["s3:PutObject"]
    resources = [
      "${aws_s3_bucket.cdebite-data-lake.arn}/raw/supabase/*",
      "${aws_s3_bucket.cdebite-data-lake.arn}/raw/s3/*",
      "${aws_s3_bucket.cdebite-data-lake.arn}/raw/google_sheets/*",
    ]
  }

  # The parameter is created outside Terraform so the key never enters state
  statement {
    sid       = "ReadGoogleKey"
    actions   = ["ssm:GetParameter"]
    resources = ["arn:aws:ssm:eu-central-1:${data.aws_caller_identity.current.account_id}:parameter/cdebite/google/service_account"]
  }

  statement {
    sid       = "ListRawS3" # needed to skip files already copied
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.cdebite-data-lake.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["raw/s3/*"]
    }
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