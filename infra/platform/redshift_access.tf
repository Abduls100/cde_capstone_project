# Lets the Airflow role (cde-pipeline) read the lake and drive Redshift through the Data API.
# Separate file so iam.tf stays untouched.

data "aws_iam_policy_document" "pipeline_redshift" {
  statement {
    sid       = "ReadRawForLoad" # schema inspection before COPY
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.cdebite-data-lake.arn}/raw/*"]
  }

  statement {
    sid       = "ListRawForLoad"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.cdebite-data-lake.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["raw/*"]
    }
  }

  statement {
    sid       = "RunStatements"
    actions   = ["redshift-data:ExecuteStatement", "redshift-data:BatchExecuteStatement"]
    resources = [aws_redshiftserverless_workgroup.this.arn]
  }

  statement {
    sid       = "StatementStatus" # these actions do not support resource-level scoping
    actions   = ["redshift-data:DescribeStatement", "redshift-data:GetStatementResult", "redshift-data:CancelStatement"]
    resources = ["*"]
  }

  statement {
    sid       = "ReadAdminSecret"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_redshiftserverless_namespace.this.admin_password_secret_arn]
  }
}

resource "aws_iam_role_policy" "pipeline_redshift" {
  name   = "cde-pipeline-redshift"
  role   = aws_iam_role.pipeline.id
  policy = data.aws_iam_policy_document.pipeline_redshift.json
}

output "redshift_admin_secret_arn" {
  value = aws_redshiftserverless_namespace.this.admin_password_secret_arn
}