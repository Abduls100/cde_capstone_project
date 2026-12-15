# Redshift Serverless warehouse, sized and capped for a small capstone

locals {
  warehouse_region = "eu-central-1" # same region as the data lake
}

variable "my_ip" {
  type        = string
  description = "Your public IPv4 address, without /32"
}

variable "alert_email" {
  type = string
}

# ---------- Network: default VPC, reachable only from your IP ----------

data "aws_vpc" "default" {
  region  = local.warehouse_region
  default = true
}

data "aws_subnets" "default" {
  region = local.warehouse_region

  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

resource "aws_security_group" "redshift" {
  region      = local.warehouse_region
  name        = "cdebite-redshift"
  description = "Redshift access for dbt and Airflow"
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_vpc_security_group_ingress_rule" "redshift" {
  region            = local.warehouse_region
  security_group_id = aws_security_group.redshift.id
  cidr_ipv4         = "${var.my_ip}/32"
  from_port         = 5439
  to_port           = 5439
  ip_protocol       = "tcp"
}

# ---------- Role that COPY uses to read the raw layer ----------

resource "aws_iam_role" "redshift_copy" {
  name = "cdebite-redshift-copy"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = ["redshift.amazonaws.com", "redshift-serverless.amazonaws.com"] }
    }]
  })
}

resource "aws_iam_role_policy" "redshift_copy" {
  name = "read-raw-layer"
  role = aws_iam_role.redshift_copy.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${aws_s3_bucket.cdebite-data-lake.arn}/raw/*"
      },
      {
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = aws_s3_bucket.cdebite-data-lake.arn
        Condition = { StringLike = { "s3:prefix" = "raw/*" } }
      },
      {
        Effect   = "Allow"
        Action   = "s3:GetBucketLocation"
        Resource = aws_s3_bucket.cdebite-data-lake.arn
      }
    ]
  })
}

# ---------- Warehouse ----------

resource "aws_redshiftserverless_namespace" "this" {
  region                = local.warehouse_region
  namespace_name        = "cdebite"
  db_name               = "cdebite"
  admin_username        = "cdebite_admin"
  manage_admin_password = true # kept in Secrets Manager, not in code or state
  iam_roles             = [aws_iam_role.redshift_copy.arn]
  default_iam_role_arn  = aws_iam_role.redshift_copy.arn
}

resource "aws_redshiftserverless_workgroup" "this" {
  region              = local.warehouse_region
  workgroup_name      = "cdebite-wg"
  namespace_name      = aws_redshiftserverless_namespace.this.namespace_name
  base_capacity       = 4
  max_capacity        = 4
  publicly_accessible = true # limited to my_ip by the security group
  security_group_ids  = [aws_security_group.redshift.id]
  subnet_ids          = data.aws_subnets.default.ids
}

# ---------- Cost guards ----------

# 8 RPU-hours = 2 active hours a day at 4 RPU, then queries stop
resource "aws_redshiftserverless_usage_limit" "daily" {
  region        = local.warehouse_region
  resource_arn  = aws_redshiftserverless_workgroup.this.arn
  usage_type    = "serverless-compute"
  period        = "daily"
  amount        = 8
  breach_action = "deactivate"
}

resource "aws_budgets_budget" "monthly" {
  name         = "cdebite-monthly"
  budget_type  = "COST"
  limit_amount = "20"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  # Without this, credits net the cost to zero and the alert never fires
  cost_types {
    include_credit = false
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 50
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }
}

output "redshift_host" {
  value = aws_redshiftserverless_workgroup.this.endpoint[0].address
}

output "redshift_copy_role_arn" {
  value = aws_iam_role.redshift_copy.arn
}