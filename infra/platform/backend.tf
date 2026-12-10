terraform {
  backend "s3" {
    bucket       = "cdebite-tfstate-bucket"
    key          = "cdebite/platform/terrform.tfstate"
    region       = "eu-central-1"
    use_lockfile = false

  }
}