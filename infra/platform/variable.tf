variable "Environment" {
  default = "Development"

}

variable "Team" {
  default = "Data Engineering Team"

}

variable "Managed_by" {
  default = "Terraform"

}

variable "cdebite-data-lake" {
  default     = "cdebite-data-lake"
  description = "Raw data lake of CDEBite data sources"
  type        = string

}
