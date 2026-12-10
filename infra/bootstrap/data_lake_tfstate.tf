resource "aws_s3_bucket" "cdebite-tfstate-bucket" {
    bucket = "cdebite-tfstate-bucket"

    tags = {
        Name = "cdebite-infra-tfstate-storage"
        Environment = "/infra/bootstrap"
    }
}