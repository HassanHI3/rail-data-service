terraform {
  required_version = ">= 1.6"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # Bootstrap uses local state on purpose: it creates the remote state
  # bucket everything else uses. Run it once, keep terraform.tfstate safe
  # (or migrate it into the bucket afterwards, see README).
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project   = "rail-data-service"
      ManagedBy = "terraform"
      Stack     = "bootstrap"
    }
  }
}
