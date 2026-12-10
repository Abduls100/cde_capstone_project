resource "aws_s3_bucket" "cdebite-tfstate-bucket" {
  bucket = "cdebite-tfstate-bucket"

  tags = {
    Name        = "cdebite-infra-tfstate-storage"
    Environment = "/infra/bootstrap"
  }
}

resource "aws_s3_bucket" "cdebite-data-lake" {
  bucket = var.cdebite-data-lake

  tags = {
    Project     = "CDEBite"
    Purpose     = "Raw data lake"
    Name        = var.Team
    Environment = var.Environment
    Service     = "Ingestion"
    Managed_by  = var.Managed_by
  }

}

resource "aws_s3_bucket_public_access_block" "cdebite-data-lake" {
  bucket = aws_s3_bucket.cdebite-data-lake.id

  block_public_acls       = true
  ignore_public_acls      = true
  block_public_policy     = true
  restrict_public_buckets = true

}

resource "aws_s3_bucket_server_side_encryption_configuration" "cdebite-data-lake" {
  bucket = aws_s3_bucket.cdebite-data-lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }

}

resource "aws_s3_bucket_versioning" "cdebite-data-lake" {
  bucket = aws_s3_bucket.cdebite-data-lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

# output "cdebite-raw-lake-to-airflow" {
#   description = "CDEBite data lake output to Airflow ingestion tasks."
#   value       = aws_s3_bucket.cdebite-data-lake.id

# }
